package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

type containerT struct {
	container, wirePath, runtime string
	pushShim                     bool
	shimDir                      string
}

// ContainerConfig configures NewContainerConfig.
type ContainerConfig struct {
	Container string // container name or id
	WirePath  string // wire binary path inside the container; "" = /wire
	Runtime   string // docker/podman name or path; "" = detect
	// PushShim: before starting the shim, detect the container's architecture,
	// copy the matching linux wire binary to WirePath, make it executable and
	// verify it with `version --json`. The copy is skipped when WirePath already
	// reports the same version.
	PushShim bool
	// ShimDir is where the linux binaries are searched (linux-amd64/wire,
	// linux-arm64/wire, or wire-linux-<arch>); "" = next to the running executable.
	ShimDir string
}

// NewContainerConfig is NewContainer with every option.
func NewContainerConfig(c ContainerConfig) Transport {
	t := NewContainer(c.Container, c.WirePath, c.Runtime).(*containerT)
	t.pushShim, t.shimDir = c.PushShim, c.ShimDir
	return t
}

// preflightTimeout bounds the `<rt> exec <ctr> <wire> version --json` check.
const preflightTimeout = 15 * time.Second

// NewContainer returns a Transport that runs `<runtime> exec -i <container>
// <wirePath> shim` (never -t: the pipe must be 8-bit clean). runtime == ""
// detects podman, then docker; otherwise it is a name or a path. wirePath == ""
// means "/wire". Start first runs `<runtime> exec <container> <wirePath>
// version --json` so a missing runtime, container or shim, an outdated wire
// binary, or a protocol version mismatch surfaces as a clear error that
// includes the runtime's own stderr.
func NewContainer(container, wirePath, runtime string) Transport {
	if wirePath == "" {
		wirePath = "/wire"
	}
	return &containerT{container: container, wirePath: wirePath, runtime: runtime}
}

func (p *containerT) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	rt := p.runtime
	if rt == "" {
		var lastErr error
		for _, c := range []string{"podman", "docker"} {
			path, err := lookRuntime(c)
			if err == nil {
				rt = path
				break
			}
			lastErr = err
		}
		if rt == "" {
			return nil, fmt.Errorf("transport: no container runtime found (tried podman, then docker, in PATH and default install locations): %v", lastErr)
		}
	} else if path, err := lookRuntime(rt); err != nil {
		return nil, fmt.Errorf("transport: container runtime %q not found (explicit runtime; tried it as a name in PATH and as a path): %v", rt, err)
	} else {
		rt = path
	}

	if p.pushShim {
		if err := p.push(ctx, rt); err != nil {
			return nil, err
		}
	}

	pctx, cancel := context.WithTimeout(ctx, preflightTimeout)
	defer cancel()
	cmd := exec.CommandContext(pctx, rt, "exec", p.container, p.wirePath, "version", "--json")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		text := capTail(stderr.String() + stdout.String())
		if pctx.Err() != nil && ctx.Err() == nil {
			text = "preflight timed out after " + preflightTimeout.String() + "; " + text
		}
		return nil, fmt.Errorf("transport %s: cannot start shim in container %q (%s): %s (%v)",
			p.runtime0(rt), p.container, p.wirePath, text, err)
	}
	var vi wire.VersionInfo
	dec := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	if err := dec.Decode(&vi); err != nil || strings.TrimSpace(stdout.String()) == "" {
		return nil, fmt.Errorf("transport %s: the wire binary %s in container %q is too old or not a wire binary: `version --json` did not print JSON (output %q); rebuild/copy a current wire into the container",
			p.runtime0(rt), p.wirePath, p.container, capTail(stdout.String()))
	}
	if vi.ProtoVersion != proto.Version {
		return nil, fmt.Errorf("transport %s: protocol version mismatch: the wire binary %s in container %q speaks proto version %d (wire %s, %s/%s), this daemon speaks %d",
			p.runtime0(rt), p.wirePath, p.container, vi.ProtoVersion, vi.Version, vi.OS, vi.Arch, proto.Version)
	}
	return startProc(ctx, rt, "exec", "-i", p.container, p.wirePath, "shim")
}

// runtime0 is the runtime name for messages: the user's value if given, else
// the detected binary path.
func (p *containerT) runtime0(rt string) string {
	if p.runtime != "" {
		return p.runtime
	}
	return rt
}
