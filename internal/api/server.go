package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

const (
	outQueueSize = 256
	writeTimeout = 30 * time.Second
)

var errLineTooLong = errors.New("api: request line too long")

// Server serves the JSON-RPC API for a session.Service.
type Server struct {
	svc session.Service
	log *slog.Logger

	mu     sync.Mutex
	conns  map[*conn]struct{}
	lns    []net.Listener
	closed bool
	wg     sync.WaitGroup
}

// NewServer creates a server. logger may be nil.
func NewServer(svc session.Service, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Server{svc: svc, log: logger, conns: map[*conn]struct{}{}}
}

// Serve accepts connections on ln until ctx is cancelled or Close is called,
// then closes all connections and waits for them. It returns nil on a clean stop.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ln.Close()
		return nil
	}
	s.lns = append(s.lns, ln)
	s.mu.Unlock()

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			s.Close()
		case <-stop:
		}
	}()

	for {
		nc, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || ctx.Err() != nil {
				s.wg.Wait()
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			s.Close()
			return err
		}
		c := newConn(s, nc)
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			nc.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			c.serve()
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// Close stops accepting, closes all connections (and their subscriptions).
// It does not close the underlying session.Service.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	lns := s.lns
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, ln := range lns {
		ln.Close()
	}
	for _, c := range conns {
		c.close()
	}
}

type conn struct {
	s    *Server
	nc   net.Conn
	out  chan []byte
	done chan struct{}
	once sync.Once
	wg   sync.WaitGroup // writer + pumps

	mu      sync.Mutex
	nextSub uint64
	subs    map[uint64]func() // sub id -> close
}

func newConn(s *Server, nc net.Conn) *conn {
	return &conn{s: s, nc: nc, out: make(chan []byte, outQueueSize), done: make(chan struct{}), subs: map[uint64]func(){}}
}

func (c *conn) close() {
	c.once.Do(func() {
		close(c.done)
		c.nc.Close()
	})
}

func (c *conn) writer() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case b := <-c.out:
			_ = c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
			if _, err := c.nc.Write(b); err != nil {
				c.close()
				return
			}
		}
	}
}

// try enqueues without blocking.
func (c *conn) try(b []byte) bool {
	select {
	case c.out <- b:
		return true
	default:
		return false
	}
}

// send enqueues, waiting for room (used for responses and end markers).
func (c *conn) send(b []byte) bool {
	select {
	case c.out <- b:
		return true
	case <-c.done:
		return false
	}
}

func encode(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		b = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"encode failure"}}`)
	}
	return append(b, '\n')
}

func notif(method string, params any) []byte {
	return encode(wire.Notification{JSONRPC: "2.0", Method: method, Params: params})
}

func (c *conn) reply(id json.RawMessage, result any, rerr *wire.RPCError) {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	r := wire.Response{JSONRPC: "2.0", ID: id, Error: rerr}
	if rerr == nil {
		b, err := json.Marshal(result)
		if err != nil {
			r.Error = &wire.RPCError{Code: wire.CodeServer, Message: "encode result: " + err.Error()}
		} else {
			r.Result = b
		}
	}
	c.send(encode(r))
}

func readLine(r *bufio.Reader, max int) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(buf)+len(chunk) > max+2 {
			return nil, errLineTooLong
		}
		buf = append(buf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			if err == io.EOF && len(bytes.TrimSpace(buf)) > 0 {
				return bytes.TrimRight(buf, "\r\n"), nil
			}
			return nil, err
		}
		buf = bytes.TrimRight(buf, "\r\n")
		if len(buf) > max {
			return nil, errLineTooLong
		}
		return buf, nil
	}
}

func (c *conn) serve() {
	c.wg.Add(1)
	go c.writer()
	defer func() {
		c.close()
		c.mu.Lock()
		closers := make([]func(), 0, len(c.subs))
		for _, f := range c.subs {
			closers = append(closers, f)
		}
		c.subs = map[uint64]func(){}
		c.mu.Unlock()
		for _, f := range closers {
			f()
		}
		c.wg.Wait()
	}()

	br := bufio.NewReaderSize(c.nc, 64*1024)
	for {
		line, err := readLine(br, wire.MaxLine)
		if err != nil {
			if errors.Is(err, errLineTooLong) {
				c.s.log.Warn("api: oversize request line; closing connection")
				c.reply(nil, nil, &wire.RPCError{Code: wire.CodeInvalidRequest, Message: "request line too long"})
				// give the writer a moment to flush the error
				c.flush()
			}
			return
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		c.handleLine(line)
	}
}

// flush waits briefly for the outgoing queue to drain.
func (c *conn) flush() {
	for i := 0; i < 50 && len(c.out) > 0; i++ {
		select {
		case <-c.done:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
	time.Sleep(10 * time.Millisecond)
}

func (c *conn) handleLine(line []byte) {
	if line[0] == '[' {
		c.reply(nil, nil, &wire.RPCError{Code: wire.CodeInvalidRequest, Message: "batch requests not supported"})
		return
	}
	var req wire.Request
	if err := json.Unmarshal(line, &req); err != nil {
		c.reply(nil, nil, &wire.RPCError{Code: wire.CodeParse, Message: "parse error"})
		return
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		c.reply(req.ID, nil, &wire.RPCError{Code: wire.CodeInvalidRequest, Message: "invalid request"})
		return
	}
	if req.Method == wire.MethodWait {
		c.startWait(&req)
		return
	}
	var result any
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				c.s.log.Error("api: handler panic", "method", req.Method, "panic", r)
				err = fmt.Errorf("internal error")
			}
		}()
		result, err = c.dispatch(&req)
	}()
	if len(req.ID) == 0 {
		return // notification: no reply
	}
	if err != nil {
		c.reply(req.ID, nil, toRPCError(err))
		return
	}
	if sub, ok := result.(*pendingSub); ok {
		// Response must be queued before the pump can emit notifications.
		c.reply(req.ID, wire.SubResult{Subscription: sub.id, Snapshot: sub.snap}, nil)
		sub.start()
		return
	}
	c.reply(req.ID, result, nil)
}

// startWait serves session.wait asynchronously: a long wait must not block the
// connection's other requests. The wait's context is cancelled when the
// connection closes; then no reply is attempted. The response is sent exactly
// once. Params are decoded synchronously so malformed requests fail fast.
func (c *conn) startWait(req *wire.Request) {
	var p wire.WaitParams
	if err := decode(req.Params, &p); err != nil {
		if len(req.ID) > 0 {
			c.reply(req.ID, nil, toRPCError(err))
		}
		return
	}
	id := append(json.RawMessage(nil), req.ID...)
	ctx, cancel := context.WithCancel(context.Background())
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer cancel()
		go func() {
			select {
			case <-c.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		var res wire.WaitResult
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					c.s.log.Error("api: handler panic", "method", wire.MethodWait, "panic", r)
					err = fmt.Errorf("internal error")
				}
			}()
			res, err = c.s.svc.Wait(ctx, p)
		}()
		select {
		case <-c.done:
			return
		default:
		}
		if len(id) == 0 {
			return
		}
		if err != nil {
			c.reply(id, nil, toRPCError(err))
			return
		}
		c.reply(id, res, nil)
	}()
}

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", session.ErrInvalid, fmt.Sprintf(format, a...))
}

func decode(p json.RawMessage, v any) error {
	if len(p) == 0 {
		p = json.RawMessage("{}")
	}
	if err := json.Unmarshal(p, v); err != nil {
		return invalid("params: %v", err)
	}
	return nil
}

var empty = struct{}{}

func (c *conn) dispatch(req *wire.Request) (any, error) {
	svc := c.s.svc
	switch req.Method {
	case wire.MethodCreate:
		var p session.CreateParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			select {
			case <-c.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		return svc.Create(ctx, p)
	case wire.MethodList:
		var lo session.ListOptions
		if len(req.Params) > 0 && string(req.Params) != "null" {
			if err := decode(req.Params, &lo); err != nil {
				return nil, err
			}
		}
		l := svc.List(lo)
		if l == nil {
			l = []session.Info{}
		}
		return l, nil
	case wire.MethodGet:
		var p wire.SessionParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		return svc.Get(p.Session)
	case wire.MethodKill:
		var p wire.KillParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		if err := svc.Kill(p.Session, p.Sig); err != nil {
			return nil, err
		}
		return empty, nil
	case wire.MethodInput:
		var p wire.InputParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		if err := svc.Input(p.Session, p.Data); err != nil {
			return nil, err
		}
		return empty, nil
	case wire.MethodResize:
		var p wire.ResizeParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		if err := svc.Resize(p.Session, p.Cols, p.Rows); err != nil {
			return nil, err
		}
		return empty, nil
	case wire.MethodSnapshot:
		var p wire.SessionParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		return svc.Snapshot(p.Session)
	case wire.MethodStart:
		var p wire.SessionParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		st, ok := svc.(interface{ Start(id string) error })
		if !ok {
			return nil, fmt.Errorf("%w: service cannot start paused sessions", session.ErrInvalid)
		}
		if err := st.Start(p.Session); err != nil {
			return nil, err
		}
		return empty, nil
	case wire.MethodCloseStdin:
		var p wire.SessionParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		if err := svc.CloseStdin(p.Session); err != nil {
			return nil, err
		}
		return empty, nil
	case wire.MethodStreamSubscribe:
		var p wire.StreamSubParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		var sub *session.StreamSub
		var snap *session.Snapshot
		var err error
		if p.Snapshot {
			sub, snap, err = svc.SubscribeStreamSnapshot(p.Session, p.Stream)
		} else {
			sub, err = svc.SubscribeStream(p.Session, p.Stream)
		}
		if err != nil {
			return nil, err
		}
		ps := c.newSub(func(id uint64) { c.pumpStream(id, p.Session, p.Stream, sub) }, sub.Close)
		ps.snap = snap
		return ps, nil
	case wire.MethodEventsSubscribe:
		var p wire.EventsSubParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		sub, err := svc.SubscribeEvents(p.Session, session.EventFilter{FromSeq: p.FromSeq, Stream: p.Stream, Type: p.Type})
		if err != nil {
			return nil, err
		}
		return c.newSub(func(id uint64) { c.pumpEvents(id, p.Session, sub) }, sub.Close), nil
	case wire.MethodUnsubscribe:
		var p wire.UnsubParams
		if err := decode(req.Params, &p); err != nil {
			return nil, err
		}
		c.mu.Lock()
		f, ok := c.subs[p.Subscription]
		delete(c.subs, p.Subscription)
		c.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: unknown subscription", session.ErrNotFound)
		}
		f()
		return empty, nil
	}
	return nil, &wire.RPCError{Code: wire.CodeMethodNotFound, Message: "method not found: " + req.Method}
}

type pendingSub struct {
	id    uint64
	snap  *session.Snapshot
	start func()
}

// newSub registers a subscription; the pump starts after the response is queued.
func (c *conn) newSub(pump func(id uint64), closer func()) *pendingSub {
	c.mu.Lock()
	c.nextSub++
	id := c.nextSub
	var once sync.Once
	c.subs[id] = func() { once.Do(closer) }
	c.mu.Unlock()
	return &pendingSub{id: id, start: func() {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			pump(id)
			c.mu.Lock()
			delete(c.subs, id)
			c.mu.Unlock()
		}()
	}}
}

func (c *conn) pumpStream(id uint64, sid, stream string, sub *session.StreamSub) {
	var pend uint64
	tk := time.NewTicker(50 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if pend > 0 && c.try(notif(wire.NotifStreamData, wire.StreamDataParams{Subscription: id, Session: sid, Stream: stream, Dropped: pend})) {
				pend = 0
			}
		case <-c.done:
			sub.Close()
			return
		case it, ok := <-sub.C:
			if !ok {
				if pend > 0 {
					c.try(notif(wire.NotifStreamData, wire.StreamDataParams{Subscription: id, Session: sid, Stream: stream, Dropped: pend}))
				}
				c.send(notif(wire.NotifStreamEnd, wire.StreamEndParams{Subscription: id, Session: sid, Stream: stream}))
				return
			}
			if len(it.Data) == 0 && it.Dropped == 0 {
				continue
			}
			if pend > 0 {
				if c.try(notif(wire.NotifStreamData, wire.StreamDataParams{Subscription: id, Session: sid, Stream: stream, Dropped: pend})) {
					pend = 0
				}
			}
			if !c.try(notif(wire.NotifStreamData, wire.StreamDataParams{Subscription: id, Session: sid, Stream: stream, Data: it.Data, Dropped: it.Dropped})) {
				pend += it.Dropped
				if len(it.Data) > 0 {
					pend++
				}
			}
		}
	}
}

func (c *conn) pumpEvents(id uint64, sid string, sub *session.EventSub) {
	var pend uint64
	tk := time.NewTicker(50 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if pend > 0 && c.try(notif(wire.NotifEventsEvent, wire.EventParams{Subscription: id, Event: wire.DropEnvelope(sid, pend)})) {
				pend = 0
			}
		case <-c.done:
			sub.Close()
			return
		case ev, ok := <-sub.C:
			if !ok {
				if pend > 0 {
					c.try(notif(wire.NotifEventsEvent, wire.EventParams{Subscription: id, Event: wire.DropEnvelope(sid, pend)}))
				}
				c.send(notif(wire.NotifEventsEnd, wire.EventsEndParams{Subscription: id, Session: sid}))
				return
			}
			if pend > 0 {
				if c.try(notif(wire.NotifEventsEvent, wire.EventParams{Subscription: id, Event: wire.DropEnvelope(sid, pend)})) {
					pend = 0
				}
			}
			if !c.try(notif(wire.NotifEventsEvent, wire.EventParams{Subscription: id, Event: ev})) {
				pend++
			}
		}
	}
}
