package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

// copyTimeout bounds `<rt> cp` of the wire binary into the container.
const copyTimeout = 60 * time.Second

// podmanWindowsDirs returns the default Windows install locations of podman.exe.
// It is a variable so tests can substitute it.
var podmanWindowsDirs = func() []string {
	var out []string
	if pf := os.Getenv("ProgramFiles"); pf != "" {
		out = append(out, filepath.Join(pf, "RedHat", "Podman", "podman.exe"), filepath.Join(pf, "Podman", "podman.exe"))
	}
	if la := os.Getenv("LOCALAPPDATA"); la != "" {
		out = append(out, filepath.Join(la, "Programs", "Podman", "podman.exe"), filepath.Join(la, "Programs", "RedHat", "Podman", "podman.exe"))
	}
	return out
}

// lookRuntime is exec.LookPath, plus on Windows the default podman install
// locations when podman is not on PATH.
func lookRuntime(name string) (string, error) {
	return lookRuntimeIn(name, runtime.GOOS, podmanWindowsDirs())
}

func lookRuntimeIn(name, goos string, candidates []string) (string, error) {
	p, err := exec.LookPath(name)
	if err == nil {
		return p, nil
	}
	if goos == "windows" {
		base := strings.ToLower(filepath.Base(strings.ReplaceAll(name, "\\", "/")))
		if base == "podman" || base == "podman.exe" {
			for _, c := range candidates {
				if st, e := os.Stat(c); e == nil && !st.IsDir() {
					return c, nil
				}
			}
		}
	}
	return "", err
}

// normArch maps uname -m / OCI architecture names to GOARCH names.
func normArch(s string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "x86_64", "amd64", "x64":
		return "amd64", true
	case "aarch64", "arm64", "arm64/v8":
		return "arm64", true
	}
	return "", false
}

// findLinuxBinary looks for the linux wire binary for arch in dir (or, when dir
// is empty, next to the running executable). It returns every path searched.
func findLinuxBinary(dir, arch string) (string, []string, error) {
	if dir == "" {
		exe, err := os.Executable()
		if err != nil {
			return "", nil, fmt.Errorf("transport: cannot locate the running executable to find the linux-%s wire binary: %v (set ShimDir / --shim-dir)", arch, err)
		}
		dir = filepath.Dir(exe)
	}
	cands := []string{
		filepath.Join(dir, "linux-"+arch, "wire"),
		filepath.Join(dir, "wire-linux-"+arch),
		filepath.Join(dir, "wire-linux-"+arch, "wire"),
	}
	for _, c := range cands {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c, cands, nil
		}
	}
	return "", cands, fmt.Errorf("transport: push_shim: no linux/%s wire binary found; searched: %s (set ShimDir / --shim-dir)", arch, strings.Join(cands, ", "))
}

func fileSHA256(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// parseSha256sum extracts the hex digest from `sha256sum` output.
func parseSha256sum(out string) string {
	f := strings.Fields(out)
	if len(f) == 0 || len(f[0]) != 64 {
		return ""
	}
	return strings.ToLower(f[0])
}

// rtRun runs `<rt> args...` with a timeout and returns stdout and an error
// that includes the capped stderr.
func rtRun(ctx context.Context, timeout time.Duration, rt string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, rt, args...)
	var so, se bytes.Buffer
	cmd.Stdout, cmd.Stderr = &so, &se
	if err := cmd.Run(); err != nil {
		if cctx.Err() != nil && ctx.Err() == nil {
			return so.String(), fmt.Errorf("timed out after %s: %s (%v)", timeout, capTail(se.String()+so.String()), err)
		}
		return so.String(), fmt.Errorf("%s (%v)", capTail(se.String()+so.String()), err)
	}
	return so.String(), nil
}

// containerArch determines the container's GOARCH: `exec uname -m` first, then
// the container's image architecture via inspect.
func (p *containerT) containerArch(ctx context.Context, rt string) (string, error) {
	out, err1 := rtRun(ctx, preflightTimeout, rt, "exec", p.container, "uname", "-m")
	if err1 == nil {
		if a, ok := normArch(out); ok {
			return a, nil
		}
		err1 = fmt.Errorf("unrecognised uname -m output %q", capTail(out))
	}
	img, err := rtRun(ctx, preflightTimeout, rt, "inspect", "--type", "container", "--format", "{{.Image}}", p.container)
	if err == nil && strings.TrimSpace(img) != "" {
		var out2 string
		out2, err = rtRun(ctx, preflightTimeout, rt, "image", "inspect", "--format", "{{.Architecture}}", strings.TrimSpace(img))
		if err == nil {
			if a, ok := normArch(out2); ok {
				return a, nil
			}
			err = fmt.Errorf("unrecognised image architecture %q", capTail(out2))
		}
	}
	return "", fmt.Errorf("transport: push_shim: cannot determine the architecture of container %q (exec uname -m: %v; inspect: %v)", p.container, err1, err)
}

// push implements PushShim: detect arch, find the matching linux binary, copy
// it to wirePath unless the container already has a byte-identical one that
// runs, chmod, and verify with `version --json`.
//
// The up-to-date check compares SHA-256 of the local linux binary with
// `sha256sum` of the container's file, rather than comparing version strings:
// the linux binary cannot be executed on a non-linux host to read its version,
// and a content hash also detects a same-version rebuild (strictly safer than
// "same version"). The skip additionally requires `version --json` to succeed.
func (p *containerT) push(ctx context.Context, rt string) error {
	arch, err := p.containerArch(ctx, rt)
	if err != nil {
		return err
	}
	local, _, err := findLinuxBinary(p.shimDir, arch)
	if err != nil {
		return err
	}
	if want, err := fileSHA256(local); err == nil {
		if out, err := rtRun(ctx, preflightTimeout, rt, "exec", p.container, "sha256sum", p.wirePath); err == nil && parseSha256sum(out) == want {
			if _, err := p.remoteVersion(ctx, rt); err == nil {
				return nil
			}
		}
	}
	dst := p.container + ":" + p.wirePath
	if _, err := rtRun(ctx, copyTimeout, rt, "cp", local, dst); err != nil {
		// The parent directory may be missing; create it and retry once.
		if dir := path.Dir(p.wirePath); dir != "/" && dir != "." {
			if _, merr := rtRun(ctx, preflightTimeout, rt, "exec", p.container, "mkdir", "-p", dir); merr == nil {
				_, err = rtRun(ctx, copyTimeout, rt, "cp", local, dst)
			}
		}
		if err != nil {
			return fmt.Errorf("transport %s: push_shim: copying %s to %s failed: %v", p.runtime0(rt), local, dst, err)
		}
	}
	if _, err := rtRun(ctx, preflightTimeout, rt, "exec", p.container, "chmod", "755", p.wirePath); err != nil {
		return fmt.Errorf("transport %s: push_shim: chmod of %s in container %q failed: %v", p.runtime0(rt), p.wirePath, p.container, err)
	}
	if _, err := p.remoteVersion(ctx, rt); err != nil {
		return fmt.Errorf("transport %s: push_shim: the copied binary %s does not run in container %q (linux/%s): %v", p.runtime0(rt), p.wirePath, p.container, arch, err)
	}
	return nil
}

func (p *containerT) remoteVersion(ctx context.Context, rt string) (wire.VersionInfo, error) {
	var vi wire.VersionInfo
	out, err := rtRun(ctx, preflightTimeout, rt, "exec", p.container, p.wirePath, "version", "--json")
	if err != nil {
		return vi, err
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &vi); err != nil {
		return vi, fmt.Errorf("version --json did not print JSON (output %q)", capTail(out))
	}
	return vi, nil
}
