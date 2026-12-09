package transport

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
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
	closeMu sync.Mutex
	closed  bool
}

// startProc is the shared process/pipe plumbing for the local and podman
// transports. The child's stderr is passed through to os.Stderr.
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
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, os.Stderr
	if err := cmd.Start(); err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, err
	}
	inR.Close()
	outW.Close()
	p := &procConn{cmd: cmd, stdin: inW, stdout: outR, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait() // all stdio are *os.File: no copy goroutines, never blocks on pipes
		close(p.done)
	}()
	return p, nil
}

func (p *procConn) Read(b []byte) (int, error)  { return p.stdout.Read(b) }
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
