package wire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// ErrConnClosed is returned for calls on a closed or disconnected client.
var ErrConnClosed = errors.New("wire: connection closed")

type pendingCall struct {
	ch     chan callResult
	onResp func(json.RawMessage) // runs on the reader goroutine, before later messages
}

type callResult struct {
	result json.RawMessage
	err    error
}

type router interface {
	notify(method string, params json.RawMessage)
	finish()
}

// Client is a JSON-RPC client for the wire daemon. Safe for concurrent use.
type Client struct {
	nc   net.Conn
	wmu  sync.Mutex
	done chan struct{}

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]*pendingCall
	subs    map[uint64]router
	err     error
}

// Dial connects to the daemon socket at path.
func Dial(ctx context.Context, path string) (*Client, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	c := &Client{nc: nc, done: make(chan struct{}), pending: map[uint64]*pendingCall{}, subs: map[uint64]router{}}
	go c.readLoop()
	return c, nil
}

// Close closes the connection; all subscriptions end.
func (c *Client) Close() error {
	err := c.nc.Close()
	<-c.done
	return err
}

// Done is closed when the connection is gone.
func (c *Client) Done() <-chan struct{} { return c.done }

func (c *Client) readLoop() {
	br := bufio.NewReaderSize(c.nc, 64*1024)
	var rerr error
	for {
		line, err := readLine(br, clientMaxLine)
		if err != nil {
			rerr = err
			break
		}
		if len(line) == 0 {
			continue
		}
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  *RPCError       `json:"error"`
		}
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		if m.Method != "" && len(m.ID) == 0 {
			var sp struct {
				Subscription uint64 `json:"subscription"`
			}
			if json.Unmarshal(m.Params, &sp) != nil {
				continue
			}
			c.mu.Lock()
			r := c.subs[sp.Subscription]
			c.mu.Unlock()
			if r != nil {
				r.notify(m.Method, m.Params)
			}
			continue
		}
		var id uint64
		if json.Unmarshal(m.ID, &id) != nil {
			continue
		}
		c.mu.Lock()
		p := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if p == nil {
			continue
		}
		if m.Error != nil {
			p.ch <- callResult{err: m.Error}
			continue
		}
		if p.onResp != nil {
			p.onResp(m.Result)
		}
		p.ch <- callResult{result: m.Result}
	}
	if rerr == nil || errors.Is(rerr, net.ErrClosed) {
		rerr = ErrConnClosed
	}
	c.mu.Lock()
	c.err = rerr
	pend := c.pending
	subs := c.subs
	c.pending = map[uint64]*pendingCall{}
	c.subs = map[uint64]router{}
	c.mu.Unlock()
	c.nc.Close()
	for _, p := range pend {
		p.ch <- callResult{err: fmt.Errorf("%w: %v", ErrConnClosed, rerr)}
	}
	for _, r := range subs {
		r.finish()
	}
	close(c.done)
}

func (c *Client) call(ctx context.Context, method string, params any, onResp func(json.RawMessage)) (json.RawMessage, error) {
	pb, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	p := &pendingCall{ch: make(chan callResult, 1), onResp: onResp}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil, ErrConnClosed
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = p
	c.mu.Unlock()

	b, _ := json.Marshal(Request{JSONRPC: "2.0", ID: json.RawMessage(fmt.Sprint(id)), Method: method, Params: pb})
	b = append(b, '\n')
	if len(b) > MaxLine {
		c.dropPending(id)
		return nil, fmt.Errorf("%w: request too large", ErrInvalid)
	}
	c.wmu.Lock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(clientWriteTimeout))
	_, err = c.nc.Write(b)
	c.wmu.Unlock()
	if err != nil {
		c.dropPending(id)
		return nil, fmt.Errorf("%w: %v", ErrConnClosed, err)
	}
	select {
	case r := <-p.ch:
		return r.result, r.err
	case <-ctx.Done():
		c.dropPending(id)
		return nil, ctx.Err()
	}
}

func (c *Client) dropPending(id uint64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// Call performs a raw RPC; result (if non-nil) receives the decoded result.
func (c *Client) Call(ctx context.Context, method string, params, result any) error {
	r, err := c.call(ctx, method, params, nil)
	if err != nil {
		return err
	}
	if result != nil && len(r) > 0 {
		return json.Unmarshal(r, result)
	}
	return nil
}

// Create starts a session. Output produced before a later SubscribeStream
// call is not delivered to that subscription (streams are live-only).
func (c *Client) Create(ctx context.Context, p CreateParams) (Info, error) {
	var info Info
	err := c.Call(ctx, MethodCreate, p, &info)
	return info, err
}

// List lists sessions; optional ListOptions{All, Limit} (at most one is used).
func (c *Client) List(ctx context.Context, opts ...ListOptions) ([]Info, error) {
	var l []Info
	var p ListOptions
	if len(opts) > 0 {
		p = opts[0]
	}
	err := c.Call(ctx, MethodList, p, &l)
	return l, err
}

// Kill sends sig (e.g. "TERM"; "" means KILL) to the session.
func (c *Client) Kill(ctx context.Context, id, sig string) error {
	return c.Call(ctx, MethodKill, KillParams{Session: id, Sig: sig}, nil)
}

// Input sends data to the session, splitting large inputs into chunks.
func (c *Client) Input(ctx context.Context, id string, data []byte) error {
	for len(data) > 0 {
		n := min(len(data), inputChunk)
		if err := c.Call(ctx, MethodInput, InputParams{Session: id, Data: data[:n]}, nil); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

// Resize resizes a pty session.
func (c *Client) Resize(ctx context.Context, id string, cols, rows int) error {
	return c.Call(ctx, MethodResize, ResizeParams{Session: id, Cols: cols, Rows: rows}, nil)
}

// Snapshot returns the text rendering of a pty session's screen.
func (c *Client) Snapshot(ctx context.Context, id string) (Snapshot, error) {
	var s Snapshot
	err := c.Call(ctx, MethodSnapshot, SessionParams{Session: id}, &s)
	return s, err
}

// CloseStdin closes the stdin of an exec session.
func (c *Client) CloseStdin(ctx context.Context, id string) error {
	return c.Call(ctx, MethodCloseStdin, SessionParams{Session: id}, nil)
}

// subscribe issues a subscribe call and registers r before any later message is processed.
func (c *Client) subscribe(ctx context.Context, method string, params any, mk func(id uint64) router) (uint64, error) {
	return c.subscribeRes(ctx, method, params, func(sr SubResult) router { return mk(sr.Subscription) })
}

func (c *Client) subscribeRes(ctx context.Context, method string, params any, mk func(SubResult) router) (uint64, error) {
	var sid uint64
	_, err := c.call(ctx, method, params, func(res json.RawMessage) {
		var sr SubResult
		if json.Unmarshal(res, &sr) != nil {
			return
		}
		sid = sr.Subscription
		r := mk(sr)
		c.mu.Lock()
		if c.err != nil {
			c.mu.Unlock()
			r.finish()
			return
		}
		c.subs[sid] = r
		c.mu.Unlock()
	})
	if err != nil {
		return 0, err
	}
	if sid == 0 {
		return 0, errors.New("wire: bad subscribe response")
	}
	return sid, nil
}

func (c *Client) forget(id uint64) {
	c.mu.Lock()
	delete(c.subs, id)
	c.mu.Unlock()
}

func (c *Client) unsubscribe(id uint64) {
	c.mu.Lock()
	r := c.subs[id]
	delete(c.subs, id)
	c.mu.Unlock()
	if r == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = c.Call(ctx, MethodUnsubscribe, UnsubParams{Subscription: id}, nil)
	r.finish()
}

// ---- stream subscription ----

// StreamSubscription delivers decoded stream output on C. C is closed when
// the stream ends, the subscription is closed, or the connection dies.
type StreamSubscription struct {
	C <-chan StreamItem

	c    *Client
	id   uint64
	ch   chan StreamItem
	mu   sync.Mutex
	shut bool
	pend uint64

	// Snapshot is the screen snapshot the subscription starts after; set only
	// when subscribed with StreamOptions{Snapshot: true}.
	Snapshot *Snapshot
}

func (s *StreamSubscription) notify(method string, params json.RawMessage) {
	switch method {
	case NotifStreamData:
		var p StreamDataParams
		if json.Unmarshal(params, &p) != nil {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.shut {
			return
		}
		it := StreamItem{Data: p.Data, Dropped: p.Dropped}
		if s.pend > 0 {
			select {
			case s.ch <- StreamItem{Dropped: s.pend}:
				s.pend = 0
			default:
			}
		}
		select {
		case s.ch <- it:
		default:
			s.pend += it.Dropped
			if len(it.Data) > 0 {
				s.pend++
			}
		}
	case NotifStreamEnd:
		s.c.forget(s.id)
		s.finish()
	}
}

func (s *StreamSubscription) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.shut {
		s.shut = true
		close(s.ch)
	}
}

// Close unsubscribes and closes C. Idempotent.
func (s *StreamSubscription) Close() { s.c.unsubscribe(s.id); s.finish() }

// SubscribeStream subscribes to pty|stdout|stderr output of a session. With
// StreamOptions{Snapshot: true} (pty only) the daemon also returns the current
// screen in the subscription's Snapshot field, and the live stream continues
// from exactly that point.
func (c *Client) SubscribeStream(ctx context.Context, sess, stream string, opts ...StreamOptions) (*StreamSubscription, error) {
	s := &StreamSubscription{c: c, ch: make(chan StreamItem, subBuffer)}
	s.C = s.ch
	var o StreamOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	_, err := c.subscribeRes(ctx, MethodStreamSubscribe, StreamSubParams{Session: sess, Stream: stream, Snapshot: o.Snapshot}, func(sr SubResult) router {
		s.id = sr.Subscription
		s.Snapshot = sr.Snapshot
		return s
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// ---- event subscription ----

// EventSubscription delivers events on C; it is closed on events.end, Close, or disconnect.
type EventSubscription struct {
	C <-chan Envelope

	c       *Client
	id      uint64
	session string
	ch      chan Envelope
	mu      sync.Mutex
	shut    bool
	pend    uint64
}

func (s *EventSubscription) notify(method string, params json.RawMessage) {
	switch method {
	case NotifEventsEvent:
		var p EventParams
		if json.Unmarshal(params, &p) != nil {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.shut {
			return
		}
		if s.pend > 0 {
			select {
			case s.ch <- DropEnvelope(s.session, s.pend):
				s.pend = 0
			default:
			}
		}
		select {
		case s.ch <- p.Event:
		default:
			s.pend++
		}
	case NotifEventsEnd:
		s.c.forget(s.id)
		s.finish()
	}
}

func (s *EventSubscription) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.shut {
		s.shut = true
		close(s.ch)
	}
}

// Close unsubscribes and closes C. Idempotent.
func (s *EventSubscription) Close() { s.c.unsubscribe(s.id); s.finish() }

// SubscribeEvents subscribes to a session's events (replay from f.FromSeq if >= 1).
func (c *Client) SubscribeEvents(ctx context.Context, sess string, f EventFilter) (*EventSubscription, error) {
	s := &EventSubscription{c: c, session: sess, ch: make(chan Envelope, subBuffer)}
	s.C = s.ch
	_, err := c.subscribe(ctx, MethodEventsSubscribe, EventsSubParams{Session: sess, FromSeq: f.FromSeq, Stream: f.Stream, Type: f.Type}, func(id uint64) router {
		s.id = id
		return s
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Get returns the Info of one session (ErrNotFound if unknown).
func (c *Client) Get(ctx context.Context, id string) (Info, error) {
	var info Info
	err := c.Call(ctx, MethodGet, SessionParams{Session: id}, &info)
	return info, err
}

// Start releases a session created with CreateParams.Paused: its byte streams
// start flowing. Subscribe to the streams first to receive all output.
func (c *Client) Start(ctx context.Context, id string) error {
	return c.Call(ctx, MethodStart, SessionParams{Session: id}, nil)
}

// Wait blocks until one of the conditions in p holds, the session ends, or
// p.TimeoutMS elapses (see WaitParams). The condition is evaluated by the
// daemon on screen changes, not by polling. ctx should outlive TimeoutMS
// (DefaultWaitTimeout if 0).
func (c *Client) Wait(ctx context.Context, p WaitParams) (WaitResult, error) {
	var r WaitResult
	err := c.Call(ctx, MethodWait, p, &r)
	return r, err
}
