package transport

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormArch(t *testing.T) {
	for in, want := range map[string]string{"x86_64\n": "amd64", "aarch64": "arm64", "arm64": "arm64", "amd64": "amd64"} {
		if got, ok := normArch(in); !ok || got != want {
			t.Errorf("normArch(%q)=%q,%v", in, got, ok)
		}
	}
	if _, ok := normArch("riscv64"); ok {
		t.Error("riscv64 should be unknown")
	}
}

func TestFindLinuxBinary(t *testing.T) {
	for _, layout := range []string{"linux-amd64/wire", "wire-linux-amd64", "wire-linux-amd64/wire"} {
		dir := t.TempDir()
		f := filepath.Join(dir, filepath.FromSlash(layout))
		os.MkdirAll(filepath.Dir(f), 0o755)
		os.WriteFile(f, []byte("x"), 0o755)
		got, _, err := findLinuxBinary(dir, "amd64")
		if err != nil || got != f {
			t.Errorf("%s: got %q, %v", layout, got, err)
		}
	}
	dir := t.TempDir()
	_, searched, err := findLinuxBinary(dir, "arm64")
	if err == nil || len(searched) != 3 || !strings.Contains(err.Error(), "linux/arm64") {
		t.Fatalf("err=%v searched=%v", err, searched)
	}
	for _, s := range searched {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("error lacks %s: %v", s, err)
		}
	}
}

func TestHashHelpers(t *testing.T) {
	f := filepath.Join(t.TempDir(), "f")
	os.WriteFile(f, []byte("abc"), 0o644)
	h, err := fileSHA256(f)
	const abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if err != nil || h != abc {
		t.Fatalf("%q %v", h, err)
	}
	if parseSha256sum(abc+"  /wire\n") != abc || parseSha256sum("sha256sum: not found") != "" {
		t.Error("parseSha256sum")
	}
}

func TestLookRuntimeIn(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "podman.exe")
	os.WriteFile(fake, []byte("x"), 0o755)
	t.Setenv("PATH", t.TempDir())
	if got, err := lookRuntimeIn("podman", "windows", []string{filepath.Join(dir, "nope.exe"), fake}); err != nil || got != fake {
		t.Fatalf("got %q %v", got, err)
	}
	if _, err := lookRuntimeIn("podman", "linux", []string{fake}); err == nil {
		t.Error("non-windows must not use candidates")
	}
	if _, err := lookRuntimeIn("docker", "windows", []string{fake}); err == nil {
		t.Error("docker must not use podman candidates")
	}
}
