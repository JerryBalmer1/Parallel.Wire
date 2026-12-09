package wire

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// TestNoHeavyDependencies keeps the public package standard-library only.
func TestNoHeavyDependencies(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not on PATH")
	}
	out, err := exec.Command(gobin, "list", "-deps", "-f", "{{.ImportPath}}", ".").CombinedOutput()
	if err != nil {
		t.Skipf("go list failed: %v\n%s", err, out)
	}
	forbidden := []string{
		"yamux", "creack/pty", "golang.org/x/", "tuios.dev", "charmbracelet",
		"parallel.wire/internal/", "parallel.wire/cmd/",
	}
	for _, p := range strings.Fields(string(out)) {
		for _, f := range forbidden {
			if strings.Contains(p, f) {
				// golang.org/x/ is only tolerated inside the standard library vendor tree.
				if f == "golang.org/x/" && strings.HasPrefix(p, "vendor/") {
					continue
				}
				t.Errorf("package wire depends on forbidden %q (via %s)", f, p)
			}
		}
	}
}

func TestRPCErrorIs(t *testing.T) {
	cases := map[error]int{
		ErrNotFound: CodeNotFound, ErrInvalid: CodeInvalidParams, ErrNotRunning: CodeNotRunning,
		ErrLimit: CodeLimit, ErrClosed: CodeClosed, ErrNotRecorded: CodeNotRecorded,
	}
	for sentinel, code := range cases {
		if CodeFor(sentinel) != code {
			t.Errorf("CodeFor(%v) = %d, want %d", sentinel, CodeFor(sentinel), code)
		}
		e := &RPCError{Code: code}
		if !errors.Is(e, sentinel) {
			t.Errorf("code %d does not match %v", code, sentinel)
		}
	}
	if errors.Is(&RPCError{Code: CodeServer}, ErrNotFound) {
		t.Error("server error matched ErrNotFound")
	}
}
