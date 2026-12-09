//go:build linux

package transport

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeRT writes a fake container runtime script. MODE env selects behaviour.
func fakeRT(t *testing.T) (rt, argsFile string) {
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	rt = filepath.Join(dir, "fakert")
	script := `#!/bin/sh
echo "$@" >> "` + argsFile + `"
case "$FAKE_MODE" in
nocontainer) echo 'Error: no container with name or ID "x" found' >&2; exit 125;;
perm) echo 'OCI runtime error: exec: permission denied' >&2; exit 126;;
esac
if [ "$4" = "version" ]; then echo "wire test"; exit 0; fi
if [ "$FAKE_MODE" = "diesearly" ]; then echo "shim boom" >&2; exit 3; fi
exec cat
`
	if err := os.WriteFile(rt, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return
}

func TestPodmanPreflightErrors(t *testing.T) {
	rt, args := fakeRT(t)
	for mode, want := range map[string]string{
		"nocontainer": `no container with name or ID "x" found`,
		"perm":        "permission denied",
	} {
		t.Setenv("FAKE_MODE", mode)
		_, err := NewPodman("ctr", "/wire", rt).Start(context.Background())
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), `"ctr"`) {
			t.Fatalf("%s: err=%v", mode, err)
		}
	}
	b, _ := os.ReadFile(args)
	if strings.Contains(string(b), "shim") || strings.Contains(string(b), "-t") {
		t.Fatalf("unexpected args: %s", b)
	}
}

func TestPodmanMissingRuntimeNamed(t *testing.T) {
	_, err := NewPodman("c", "", "no-such-rt").Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "no-such-rt") {
		t.Fatalf("err=%v", err)
	}
	t.Setenv("PATH", t.TempDir())
	_, err = NewPodman("c", "", "").Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "podman") || !strings.Contains(err.Error(), "docker") {
		t.Fatalf("err=%v", err)
	}
}

func TestPodmanHappyPathNoTTY(t *testing.T) {
	rt, args := fakeRT(t)
	c, err := NewPodman("ctr", "/wire", rt).Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "hello" {
		t.Fatalf("%q %v", buf, err)
	}
	b, _ := os.ReadFile(args)
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 || lines[0] != "exec ctr /wire version" || lines[1] != "exec -i ctr /wire shim" {
		t.Fatalf("args: %q", lines)
	}
	for _, l := range lines {
		for _, f := range strings.Fields(l) {
			if f == "-t" || f == "-it" || f == "-ti" {
				t.Fatalf("tty flag in %q", l)
			}
		}
	}
}

func TestEarlyDeathCarriesStderr(t *testing.T) {
	rt, _ := fakeRT(t)
	t.Setenv("FAKE_MODE", "diesearly")
	c, err := NewPodman("ctr", "/wire", rt).Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Read(make([]byte, 1))
	if err == nil || !strings.Contains(err.Error(), "shim boom") {
		t.Fatalf("err=%v", err)
	}
}
