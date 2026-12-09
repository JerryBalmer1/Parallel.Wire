package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// closeGrace is how long Close waits for the process to exit after its stdin
// is closed before killing it.
const closeGrace = 2 * time.Second

type local struct{ exe string }

// NewLocal returns a Transport that runs `exe shim` as a child process
// (exe == "" means the current executable).
func NewLocal(exe string) Transport { return &local{exe: exe} }

func (l *local) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	exe := l.exe
	if exe == "" {
		var err error
		if exe, err = os.Executable(); err != nil {
			return nil, err
		}
	}
	return startProc(ctx, exe, "shim")
}

// procConn joins a child's stdin/stdout into one ReadWriteCloser.
type procConn struct {
	cmd     *exec.Cmd
	stdin   *os.File // write end to child
	stdout  *os.File // read end from child
	done    chan struct{}
	errDone chan struct{} // closed when the stderr forwarder has drained
	tail    *tailBuf
	sawData bool // any byte ever read from stdout (Read is single-reader)
	closeMu sync.Mutex
	closed  bool
}

// startProc is the shared process/pipe plumbing for the local and podman
// transports. The child's stderr is forwarded to os.Stderr and its tail is
// kept for diagnosing a child that dies before speaking.
func startProc(ctx context.Context, name string, args ...string) (io.ReadWriteCloser, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, err
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		errR.Close()
		errW.Close()
		return nil, err
	}
	// Not CommandContext: that SIGKILLs the shim at once, before it can kill its
	// children. On cancellation the pipe is closed gracefully instead (stdin
	// EOF -> the shim kills its children and exits; killed after closeGrace).
	cmd := exec.Command(name, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, errW
	if err := cmd.Start(); err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		errR.Close()
		errW.Close()
		return nil, err
	}
	inR.Close()
	outW.Close()
	errW.Close()
	p := &procConn{cmd: cmd, stdin: inW, stdout: outR, done: make(chan struct{}),
		errDone: make(chan struct{}), tail: &tailBuf{max: stderrTailMax}}
	go func() {
		defer close(p.errDone)
		defer errR.Close()
		_, _ = io.Copy(io.MultiWriter(os.Stderr, p.tail), errR)
	}()
	go func() {
		select {
		case <-ctx.Done():
			_ = p.Close()
		case <-p.done:
		}
	}()
	go func() {
		_ = cmd.Wait() // all stdio are *os.File: no copy goroutines, never blocks on pipes
		close(p.done)
	}()
	return p, nil
}

// Read reads from the child. If the pipe dies before the child ever wrote a
// byte (the shim never spoke), the error carries the child's stderr tail.
func (p *procConn) Read(b []byte) (int, error) {
	n, err := p.stdout.Read(b)
	if n > 0 {
		p.sawData = true
	}
	if err != nil && !p.sawData {
		select {
		case <-p.done:
		case <-time.After(2 * time.Second):
		}
		select {
		case <-p.errDone:
		case <-time.After(500 * time.Millisecond):
		}
		if t := p.tail.String(); t != "" {
			err = fmt.Errorf("%w (child exited before speaking; stderr: %s)", err, t)
		}
	}
	return n, err
}

func (p *procConn) Write(b []byte) (int, error) { return p.stdin.Write(b) }

// Close closes the child's stdin, kills it if it has not exited after a short
// grace period, and reaps it. Idempotent and safe for concurrent use.
func (p *procConn) Close() error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		<-p.done
		return nil
	}
	p.closed = true
	_ = p.stdin.Close()
	select {
	case <-p.done:
	case <-time.After(closeGrace):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	_ = p.stdout.Close()
	return nil
}

var errNotImplemented = errors.New("transport: not implemented")

// stderrTailMax bounds the captured child stderr (and error text derived from it).
const stderrTailMax = 2048

// tailBuf keeps the last max bytes written to it.
type tailBuf struct {
	mu  sync.Mutex
	max int
	b   []byte
}

func (t *tailBuf) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if len(t.b) > t.max {
		t.b = append(t.b[:0], t.b[len(t.b)-t.max:]...)
	}
	return len(p), nil
}

func (t *tailBuf) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.b))
}

// capTail trims s and keeps at most its last stderrTailMax bytes.
func capTail(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > stderrTailMax {
		s = "..." + s[len(s)-stderrTailMax:]
	}
	return s
}
