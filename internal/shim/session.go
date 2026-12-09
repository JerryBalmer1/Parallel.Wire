//go:build linux

package shim

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/creack/pty"
	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

var sigNums = map[string]syscall.Signal{
	"INT": syscall.SIGINT, "TERM": syscall.SIGTERM, "KILL": syscall.SIGKILL,
	"HUP": syscall.SIGHUP, "QUIT": syscall.SIGQUIT, "USR1": syscall.SIGUSR1, "USR2": syscall.SIGUSR2,
}

var sigNames = map[syscall.Signal]string{
	syscall.SIGINT: "INT", syscall.SIGTERM: "TERM", syscall.SIGKILL: "KILL", syscall.SIGHUP: "HUP",
	syscall.SIGQUIT: "QUIT", syscall.SIGUSR1: "USR1", syscall.SIGUSR2: "USR2", syscall.SIGSEGV: "SEGV",
	syscall.SIGABRT: "ABRT", syscall.SIGPIPE: "PIPE", syscall.SIGALRM: "ALRM", syscall.SIGBUS: "BUS",
	syscall.SIGFPE: "FPE", syscall.SIGILL: "ILL", syscall.SIGTRAP: "TRAP",
}

type session struct {
	srv  *server
	id   string
	kind string
	cmd  *exec.Cmd
	pgid int

	mu      sync.Mutex
	streams map[string]*yamux.Stream
	want    int
	bound   chan struct{}
	reaped  bool

	exitCh chan struct{} // closed once the child is reaped
	exited atomic.Bool   // set once the child is reaped (by run, before armIdle)
	status syscall.WaitStatus

	stdinW     *os.File
	stdinOnce  sync.Once
	readEnds   map[string]*os.File // exec: stdout, stderr, events; pty: events
	ptmx       *os.File
	ptmxMu     sync.Mutex // serializes resize against closing the pty master
	ptmxClosed bool
}

func (srv *server) startSession(sp *proto.Spawn) (*session, error) {
	s := &session{
		srv: srv, id: sp.ID, kind: sp.Kind,
		streams:  map[string]*yamux.Stream{},
		want:     len(proto.StreamsFor(sp.Kind)),
		bound:    make(chan struct{}),
		exitCh:   make(chan struct{}),
		readEnds: map[string]*os.File{},
	}
	var toClose []*os.File
	fail := func(err error) (*session, error) {
		for _, f := range toClose {
			f.Close()
		}
		return nil, err
	}
	pipe := func() (r, w *os.File, err error) {
		r, w, err = os.Pipe()
		if err == nil {
			toClose = append(toClose, r, w)
		}
		return
	}

	cmd := exec.Command(sp.Argv[0], sp.Argv[1:]...)
	cmd.Env = append(append(os.Environ(), sp.Env...), "WIRE_EVENT_FD=3")
	cmd.Dir = sp.Cwd
	evR, evW, err := pipe()
	if err != nil {
		return fail(err)
	}
	cmd.ExtraFiles = []*os.File{evW}

	if sp.Kind == proto.KindExec {
		inR, inW, err := pipe()
		if err != nil {
			return fail(err)
		}
		outR, outW, err := pipe()
		if err != nil {
			return fail(err)
		}
		errR, errW, err := pipe()
		if err != nil {
			return fail(err)
		}
		cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, errW
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			return fail(err)
		}
		inR.Close()
		outW.Close()
		errW.Close()
		evW.Close()
		s.stdinW = inW
		s.readEnds[proto.StreamStdout] = outR
		s.readEnds[proto.StreamStderr] = errR
		s.readEnds[proto.StreamEvents] = evR
	} else {
		ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: uint16(sp.Rows), Cols: uint16(sp.Cols)})
		if err != nil {
			return fail(err)
		}
		evW.Close()
		s.ptmx = ptmx
		s.readEnds[proto.StreamEvents] = evR
	}
	s.cmd = cmd
	s.pgid = cmd.Process.Pid // Setpgid / Setsid: group id == pid
	go func() {
		_ = cmd.Wait()
		s.mu.Lock()
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
			s.status = ws
		}
		s.reaped = true
		s.mu.Unlock()
		close(s.exitCh)
	}()
	return s, nil
}

func (s *session) bind(name string, st *yamux.Stream) error {
	if !proto.ValidStream(s.kind, name) {
		return fmt.Errorf("invalid for kind %s", s.kind)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.streams[name]; dup {
		return errors.New("already bound")
	}
	s.streams[name] = st
	if len(s.streams) == s.want {
		close(s.bound)
	}
	return nil
}

func (s *session) signalGroup(sig syscall.Signal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reaped {
		return errors.New("process already exited")
	}
	return syscall.Kill(-s.pgid, sig)
}

func (s *session) signal(name string) error {
	sig, ok := sigNums[name]
	if !ok {
		return errors.New("unknown signal")
	}
	return s.signalGroup(sig)
}

// kill SIGKILLs the whole process group, even if the leader is already reaped
// (descendants may remain; the group id cannot be reused while any member lives).
func (s *session) kill() { _ = syscall.Kill(-s.pgid, syscall.SIGKILL) }

func (s *session) resize(cols, rows int) error {
	if s.ptmx == nil {
		return errors.New("not a pty session")
	}
	s.ptmxMu.Lock()
	defer s.ptmxMu.Unlock()
	if s.ptmxClosed {
		return errors.New("pty closed")
	}
	return pty.Setsize(s.ptmx, &pty.Winsize{Rows: uint16(rows), Cols: uint16(cols)})
}

func (s *session) closeStdin() {
	if s.stdinW != nil {
		s.stdinOnce.Do(func() { s.stdinW.Close() })
	}
}

func (s *session) run() {
	defer s.srv.wg.Done()
	defer func() {
		s.srv.mu.Lock()
		delete(s.srv.sessions, s.id)
		s.srv.mu.Unlock()
	}()

	pumping := false
	t := time.NewTimer(bindTimeout)
	select {
	case <-s.bound:
		pumping = true
	case <-t.C:
		s.srv.sendErr(s.id, "streams not bound within %v; killing", bindTimeout)
		s.kill()
	case <-s.srv.ctx.Done():
		s.kill()
	}
	t.Stop()

	var outsDone <-chan struct{}
	if pumping {
		outsDone = s.startPumps()
	} else {
		c := make(chan struct{})
		close(c)
		outsDone = c
	}

	<-s.exitCh
	// Output is never cut: bytes the child already wrote are always delivered.
	// After exit only idle time on the child side is bounded (see pump); time
	// blocked writing to the daemon never counts.
	s.armIdle()
	<-outsDone
	s.closeAll()

	s.mu.Lock()
	ws := s.status
	s.mu.Unlock()
	ex := &proto.Exited{ID: s.id}
	if ws.Signaled() {
		ex.Code = -1
		sig := ws.Signal()
		if n, ok := sigNames[sig]; ok {
			ex.Signal = n
		} else {
			ex.Signal = fmt.Sprintf("SIG%d", int(sig))
		}
	} else {
		ex.Code = ws.ExitStatus()
	}
	s.srv.send(ex)
}

// armIdle starts the post-exit idle bound on reads already in flight.
func (s *session) armIdle() {
	s.exited.Store(true)
	dl := time.Now().Add(drainTimeout)
	for _, f := range s.readEnds {
		_ = f.SetReadDeadline(dl)
	}
	if s.ptmx != nil {
		_ = s.ptmx.SetReadDeadline(dl)
	}
}

// pump copies src to dst with one fixed buffer (bounded memory). Before the
// child exits reads block indefinitely. After exit, a drainTimeout read
// deadline is re-armed before every read, so a pipe held open by a descendant
// is abandoned only after drainTimeout with nothing readable; time spent
// blocked in dst.Write is never measured. Any read error (EOF, EIO from a
// pty, deadline) ends the stream.
func (s *session) pump(dst io.Writer, src *os.File) {
	buf := make([]byte, 32*1024)
	for {
		if s.exited.Load() {
			_ = src.SetReadDeadline(time.Now().Add(drainTimeout))
		}
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *session) closeAll() {
	s.closeStdin()
	for _, f := range s.readEnds {
		f.Close()
	}
	if s.ptmx != nil {
		s.ptmxMu.Lock()
		if !s.ptmxClosed {
			s.ptmxClosed = true
			s.ptmx.Close()
		}
		s.ptmxMu.Unlock()
	}
	s.mu.Lock()
	for _, st := range s.streams {
		_ = st.Close()
	}
	s.mu.Unlock()
}

// startPumps begins copying and returns a channel closed when every output
// pump has finished (and its stream was FIN'd).
func (s *session) startPumps() <-chan struct{} {
	var outs sync.WaitGroup
	out := func(dst *yamux.Stream, src *os.File) {
		outs.Add(1)
		go func() {
			defer outs.Done()
			s.pump(dst, src)
			_ = dst.Close()
		}()
	}
	s.mu.Lock()
	streams := make(map[string]*yamux.Stream, len(s.streams))
	for k, v := range s.streams {
		streams[k] = v
	}
	s.mu.Unlock()

	out(streams[proto.StreamEvents], s.readEnds[proto.StreamEvents])
	if s.kind == proto.KindExec {
		out(streams[proto.StreamStdout], s.readEnds[proto.StreamStdout])
		out(streams[proto.StreamStderr], s.readEnds[proto.StreamStderr])
		go func() {
			_, _ = io.Copy(s.stdinW, streams[proto.StreamStdin])
			s.closeStdin()
		}()
	} else {
		pst := streams[proto.StreamPTY]
		out(pst, s.ptmx)
		go func() { _, _ = io.Copy(s.ptmx, pst) }()
	}
	done := make(chan struct{})
	go func() { outs.Wait(); close(done) }()
	return done
}
