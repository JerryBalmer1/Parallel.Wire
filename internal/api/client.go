package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
)

const (
	clientMaxLine = 16 << 20
	subBuffer     = 1024
	inputChunk    = 256 << 10
)

// ErrClosed is returned for calls on a closed or disconnected client.
var ErrClosed = errors.New("api: connection closed")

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
		rerr = ErrClosed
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
		p.ch <- callResult{err: fmt.Errorf("%w: %v", ErrClosed, rerr)}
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
		return nil, ErrClosed
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = p
	c.mu.Unlock()

	b, _ := json.Marshal(request{JSONRPC: "2.0", ID: json.RawMessage(fmt.Sprint(id)), Method: method, Params: pb})
	b = append(b, '\n')
	if len(b) > MaxLine {
		c.dropPending(id)
		return nil, fmt.Errorf("%w: request too large", session.ErrInvalid)
	}
	c.wmu.Lock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	_, err = c.nc.Write(b)
	c.wmu.Unlock()
	if err != nil {
		c.dropPending(id)
		return nil, fmt.Errorf("%w: %v", ErrClosed, err)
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

func (c *Client) Create(ctx context.Context, p session.CreateParams) (session.Info, error) {
	var info session.Info
	err := c.Call(ctx, "session.create", p, &info)
	return info, err
}

func (c *Client) List(ctx context.Context) ([]session.Info, error) {
	var l []session.Info
	err := c.Call(ctx, "session.list", struct{}{}, &l)
	return l, err
}

func (c *Client) Kill(ctx context.Context, id, sig string) error {
	return c.Call(ctx, "session.kill", killParams{Session: id, Sig: sig}, nil)
}

// Input sends data to the session, splitting large inputs into chunks.
func (c *Client) Input(ctx context.Context, id string, data []byte) error {
	for len(data) > 0 {
		n := min(len(data), inputChunk)
		if err := c.Call(ctx, "session.input", inputParams{Session: id, Data: data[:n]}, nil); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (c *Client) Resize(ctx context.Context, id string, cols, rows int) error {
	return c.Call(ctx, "session.resize", resizeParams{Session: id, Cols: cols, Rows: rows}, nil)
}

func (c *Client) Snapshot(ctx context.Context, id string) (session.Snapshot, error) {
	var s session.Snapshot
	err := c.Call(ctx, "session.snapshot", sessionParams{Session: id}, &s)
	return s, err
}

func (c *Client) CloseStdin(ctx context.Context, id string) error {
	return c.Call(ctx, "session.close_stdin", sessionParams{Session: id}, nil)
}

// subscribe issues a subscribe call and registers r before any later message is processed.
func (c *Client) subscribe(ctx context.Context, method string, params any, mk func(id uint64) router) (uint64, error) {
	var sid uint64
	_, err := c.call(ctx, method, params, func(res json.RawMessage) {
		var sr subResult
		if json.Unmarshal(res, &sr) != nil {
			return
		}
		sid = sr.Subscription
		r := mk(sid)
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
		return 0, errors.New("api: bad subscribe response")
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
	_ = c.Call(ctx, "unsubscribe", unsubParams{Subscription: id}, nil)
	r.finish()
}

// ---- stream subscription ----

// StreamSubscription delivers decoded stream output on C. C is closed when
// the stream ends, the subscription is closed, or the connection dies.
type StreamSubscription struct {
	C <-chan session.StreamItem

	c    *Client
	id   uint64
	ch   chan session.StreamItem
	mu   sync.Mutex
	shut bool
	pend uint64
}

func (s *StreamSubscription) notify(method string, params json.RawMessage) {
	switch method {
	case NotifStreamData:
		var p streamDataParams
		if json.Unmarshal(params, &p) != nil {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.shut {
			return
		}
		it := session.StreamItem{Data: p.Data, Dropped: p.Dropped}
		if s.pend > 0 {
			select {
			case s.ch <- session.StreamItem{Dropped: s.pend}:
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

// SubscribeStream subscribes to pty|stdout|stderr output of a session.
func (c *Client) SubscribeStream(ctx context.Context, sess, stream string) (*StreamSubscription, error) {
	s := &StreamSubscription{c: c, ch: make(chan session.StreamItem, subBuffer)}
	s.C = s.ch
	id, err := c.subscribe(ctx, "stream.subscribe", streamSubParams{Session: sess, Stream: stream}, func(id uint64) router {
		s.id = id
		return s
	})
	if err != nil {
		return nil, err
	}
	s.id = id
	return s, nil
}

// ---- event subscription ----

// EventSubscription delivers events on C; it is closed on events.end, Close, or disconnect.
type EventSubscription struct {
	C <-chan session.Envelope

	c       *Client
	id      uint64
	session string
	ch      chan session.Envelope
	mu      sync.Mutex
	shut    bool
	pend    uint64
}

func (s *EventSubscription) notify(method string, params json.RawMessage) {
	switch method {
	case NotifEventsEvent:
		var p eventParams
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
			case s.ch <- dropEnvelope(s.session, s.pend):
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
func (c *Client) SubscribeEvents(ctx context.Context, sess string, f session.EventFilter) (*EventSubscription, error) {
	s := &EventSubscription{c: c, session: sess, ch: make(chan session.Envelope, subBuffer)}
	s.C = s.ch
	id, err := c.subscribe(ctx, "events.subscribe", eventsSubParams{Session: sess, FromSeq: f.FromSeq, Stream: f.Stream, Type: f.Type}, func(id uint64) router {
		s.id = id
		return s
	})
	if err != nil {
		return nil, err
	}
	s.id = id
	return s, nil
}
