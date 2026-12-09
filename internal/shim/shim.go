//go:build linux

// Package shim implements the remote side of the Parallel.Wire protocol
// (docs/protocol.md): a yamux server over a byte pipe that spawns and
// supervises child processes. stdout carries protocol bytes only; all logging
// goes to stderr. The daemon is not trusted to be bug-free: nothing it sends
// may crash the shim.
package shim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

const (
	handshakeTimeout = 10 * time.Second
	bindTimeout      = 10 * time.Second
	drainTimeout     = 2 * time.Second
	maxSessions      = 256
	maxPendingStream = 2048
)

type rwc struct {
	io.Reader
	io.Writer
	in, out any
}

func (c rwc) Close() error {
	var err error
	if x, ok := c.in.(io.Closer); ok {
		err = x.Close()
	}
	if x, ok := c.out.(io.Closer); ok {
		if e := x.Close(); err == nil {
			err = e
		}
	}
	return err
}

type server struct {
	ctx  context.Context
	sess *yamux.Session
	ctl  *yamux.Stream
	log  *slog.Logger

	ctlMu sync.Mutex

	mu       sync.Mutex
	sessions map[string]*session
	wg       sync.WaitGroup
	pending  atomic.Int32
}

// Run serves the protocol over in/out until the control stream closes, the
// yamux session dies or ctx is cancelled. It returns nil on a clean close of
// control and an error on protocol failure (the process should exit non-zero).
func Run(ctx context.Context, in io.Reader, out io.Writer) error {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := yamux.DefaultConfig()
	cfg.EnableKeepAlive = false
	cfg.LogOutput = io.Discard
	cfg.AcceptBacklog = 64
	sess, err := yamux.Server(rwc{Reader: in, Writer: out, in: in, out: out}, cfg)
	if err != nil {
		return fmt.Errorf("shim: yamux: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer sess.Close()
	go func() {
		select {
		case <-ctx.Done():
			sess.Close()
		case <-sess.CloseChan():
		}
	}()

	actx, acancel := context.WithTimeout(ctx, handshakeTimeout)
	ctl, err := sess.AcceptStreamWithContext(actx)
	acancel()
	if err != nil {
		return fmt.Errorf("shim: accept control stream: %w", err)
	}
	srv := &server{ctx: ctx, sess: sess, ctl: ctl, log: log, sessions: map[string]*session{}}

	_ = ctl.SetReadDeadline(time.Now().Add(handshakeTimeout))
	m, err := proto.ReadMsg(ctl)
	_ = ctl.SetReadDeadline(time.Time{})
	if err != nil {
		if errors.Is(err, proto.ErrVersion) {
			_ = proto.WriteMsg(ctl, &proto.Hello{ProtoVersion: proto.Version})
		}
		return fmt.Errorf("shim: hello: %w", err)
	}
	if _, ok := m.(*proto.Hello); !ok {
		return fmt.Errorf("shim: expected hello, got %T", m)
	}
	if err := proto.WriteMsg(ctl, &proto.Hello{ProtoVersion: proto.Version}); err != nil {
		return fmt.Errorf("shim: write hello: %w", err)
	}

	go srv.acceptLoop()
	err = srv.controlLoop()
	srv.shutdown()
	return err
}

func (srv *server) send(msg any) {
	srv.ctlMu.Lock()
	defer srv.ctlMu.Unlock()
	_ = srv.ctl.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if err := proto.WriteMsg(srv.ctl, msg); err != nil {
		srv.log.Debug("control write failed", "err", err)
	}
}

func (srv *server) sendErr(id, format string, a ...any) {
	srv.send(&proto.Error{ID: id, Message: fmt.Sprintf(format, a...)})
}

func (srv *server) get(id string) *session {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.sessions[id]
}

func (srv *server) controlLoop() error {
	for {
		m, err := proto.ReadMsg(srv.ctl)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, yamux.ErrStreamClosed) ||
				errors.Is(err, yamux.ErrSessionShutdown) || errors.Is(err, io.ErrClosedPipe) {
				return nil
			}
			return fmt.Errorf("shim: control: %w", err)
		}
		switch m := m.(type) {
		case *proto.Spawn:
			srv.handleSpawn(m)
		case *proto.Open:
			if s := srv.get(m.ID); s == nil {
				srv.log.Debug("open for unknown session", "id", m.ID)
			} else if !proto.ValidStream(s.kind, m.Stream) {
				srv.sendErr(m.ID, "stream %q invalid for kind %s", m.Stream, s.kind)
			}
		case *proto.Resize:
			if s := srv.get(m.ID); s == nil {
				srv.log.Debug("resize for unknown session", "id", m.ID)
			} else if err := s.resize(m.Cols, m.Rows); err != nil {
				srv.sendErr(m.ID, "resize: %v", err)
			}
		case *proto.Signal:
			if s := srv.get(m.ID); s == nil {
				srv.log.Debug("signal for unknown session", "id", m.ID)
			} else if err := s.signal(m.Sig); err != nil {
				srv.sendErr(m.ID, "signal: %v", err)
			}
		case *proto.CloseStdin:
			if s := srv.get(m.ID); s != nil {
				s.closeStdin()
			}
		default:
			return fmt.Errorf("shim: unexpected control message %T", m)
		}
	}
}

func (srv *server) handleSpawn(sp *proto.Spawn) {
	srv.mu.Lock()
	if _, dup := srv.sessions[sp.ID]; dup {
		srv.mu.Unlock()
		srv.sendErr(sp.ID, "duplicate session id")
		return
	}
	if len(srv.sessions) >= maxSessions {
		srv.mu.Unlock()
		srv.sendErr(sp.ID, "too many sessions")
		return
	}
	s, err := srv.startSession(sp)
	if err != nil {
		srv.mu.Unlock()
		srv.sendErr(sp.ID, "spawn: %v", err)
		return
	}
	srv.sessions[sp.ID] = s
	srv.wg.Add(1)
	srv.mu.Unlock()
	srv.send(&proto.Spawned{ID: sp.ID})
	go s.run()
}

func (srv *server) acceptLoop() {
	for {
		st, err := srv.sess.AcceptStream()
		if err != nil {
			return
		}
		if srv.pending.Add(1) > maxPendingStream {
			srv.pending.Add(-1)
			_ = st.Close()
			continue
		}
		go func() {
			defer srv.pending.Add(-1)
			srv.handleStream(st)
		}()
	}
}

func (srv *server) handleStream(st *yamux.Stream) {
	_ = st.SetReadDeadline(time.Now().Add(handshakeTimeout))
	h, err := proto.ReadHeader(st)
	_ = st.SetReadDeadline(time.Time{})
	if err != nil {
		srv.log.Warn("bad stream header", "err", err)
		_ = st.Close()
		return
	}
	s := srv.get(h.ID)
	if s == nil {
		srv.log.Warn("stream for unknown session", "id", h.ID)
		_ = st.Close()
		return
	}
	if err := s.bind(h.Stream, st); err != nil {
		srv.log.Warn("bind failed", "id", h.ID, "stream", h.Stream, "err", err)
		srv.sendErr(h.ID, "stream %s: %v", h.Stream, err)
		_ = st.Close()
	}
}

// shutdown kills every child and waits (bounded) for supervisors to finish.
func (srv *server) shutdown() {
	srv.mu.Lock()
	all := make([]*session, 0, len(srv.sessions))
	for _, s := range srv.sessions {
		all = append(all, s)
	}
	srv.mu.Unlock()
	for _, s := range all {
		s.kill()
	}
	srv.sess.Close()
	done := make(chan struct{})
	go func() { srv.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		srv.log.Warn("shutdown: supervisors did not finish")
	}
}
