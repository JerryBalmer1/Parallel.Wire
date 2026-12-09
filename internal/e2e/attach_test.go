//go:build linux

package e2e

import (
	"bytes"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/creack/pty"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
)

type ptyTerm struct {
	t   *testing.T
	f   *os.File
	cmd *exec.Cmd
	mu  sync.Mutex
	buf bytes.Buffer
	end chan struct{}
}

func startAttach(t *testing.T, args ...string) *ptyTerm {
	t.Helper()
	cmd := exec.Command(wireBin, append([]string{"attach"}, args...)...)
	cmd.Env = append(os.Environ(), "TERM=xterm")
	f, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	p := &ptyTerm{t: t, f: f, cmd: cmd, end: make(chan struct{})}
	go func() {
		b := make([]byte, 4096)
		for {
			n, err := f.Read(b)
			p.mu.Lock()
			p.buf.Write(b[:n])
			p.mu.Unlock()
			if err != nil {
				close(p.end)
				return
			}
		}
	}()
	t.Cleanup(func() { cmd.Process.Kill(); f.Close() })
	return p
}

func (p *ptyTerm) text() string { p.mu.Lock(); defer p.mu.Unlock(); return p.buf.String() }

func (p *ptyTerm) waitFor(sub string) {
	p.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(p.text(), sub) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	p.t.Fatalf("timeout waiting for %q; got %q", sub, p.text())
}

func (p *ptyTerm) waitExit() int {
	p.t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				return ee.ExitCode()
			}
			p.t.Fatal(err)
		}
		return 0
	case <-time.After(15 * time.Second):
		p.t.Fatalf("attach did not exit; output %q", p.text())
	}
	return -1
}

// wire attach --new -- sh under a real pty: type, detach (Ctrl-]), check the
// session still runs, re-attach by id, exit.
func TestAttachDetachReattach(t *testing.T) {
	e := newEnv(t, local())
	a := startAttach(t, "--socket", e.sock, "--new", "--", "sh")
	time.Sleep(500 * time.Millisecond)
	a.f.WriteString("echo ATTACH_$((1+2))\n")
	a.waitFor("ATTACH_3")
	a.f.Write([]byte{0x1d}) // detach key Ctrl-]
	if code := a.waitExit(); code != 0 {
		t.Fatalf("attach exit %d; output %q", code, a.text())
	}
	m := regexp.MustCompile(`session (\S+) is still running`).FindStringSubmatch(a.text())
	if m == nil {
		t.Fatalf("no detach message in %q", a.text())
	}
	id := m[1]
	info, err := e.mgr.Get(id)
	if err != nil || info.State != session.StateRunning {
		t.Fatalf("after detach: %+v %v", info, err)
	}

	b := startAttach(t, "--socket", e.sock, id)
	// Snapshot-first re-attach: the previous screen is repainted at once. This
	// attach client is a new terminal, so ATTACH_3 can only come from the repaint.
	b.waitFor("ATTACH_3")
	b.f.WriteString("echo AGAIN_$((2+2))\n")
	b.waitFor("AGAIN_4")
	b.f.WriteString("exit\n")
	b.waitExit()
	done := e.waitDone(id)
	if done.State != session.StateExited || done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("%+v", done)
	}
}
