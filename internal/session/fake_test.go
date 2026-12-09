package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

// ---- fake shim: the shim side of docs/protocol.md ------------------------------

type childScript func(c *fakeChild)

type fakeChild struct {
	sh      *fakeShim
	id      string
	kind    string
	argv    []string
	mu      sync.Mutex
	streams map[string]*yamux.Stream
	sigs    chan string
	resizes chan [2]int
	closeIn chan struct{}
	started bool
}

func (c *fakeChild) stream(name string) *yamux.Stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streams[name]
}

func (c *fakeChild) out(name string, b []byte) {
	c.stream(name).Write(b)
}

func (c *fakeChild) event(line string) { c.out(proto.StreamEvents, []byte(line+"\n")) }

// finish closes the output streams and reports exited.
func (c *fakeChild) finish(code int, sig string) {
	for _, n := range []string{proto.StreamPTY, proto.StreamStdout, proto.StreamStderr, proto.StreamEvents} {
		if st := c.stream(n); st != nil {
			st.Close()
		}
	}
	c.sh.send(&proto.Exited{ID: c.id, Code: code, Signal: sig})
}

type fakeShim struct {
	scripts      map[string]childScript
	helloVersion int
	onSpawn      func(sh *fakeShim, m *proto.Spawn) bool // true = handled (hostile)
	skipHello    bool

	ys       *yamux.Session
	ctl      *yamux.Stream
	wmu      sync.Mutex
	mu       sync.Mutex
	children map[string]*fakeChild
}

func (sh *fakeShim) send(msg any) {
	sh.wmu.Lock()
	defer sh.wmu.Unlock()
	proto.WriteMsg(sh.ctl, msg)
}

func (sh *fakeShim) serve(rwc io.ReadWriteCloser) {
	defer rwc.Close()
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	ys, err := yamux.Server(rwc, cfg)
	if err != nil {
		return
	}
	defer ys.Close()
	sh.ys = ys
	sh.children = map[string]*fakeChild{}
	ctl, err := ys.AcceptStream()
	if err != nil {
		return
	}
	sh.ctl = ctl
	if _, err := proto.ReadMsg(ctl); err != nil {
		return
	}
	v := sh.helloVersion
	if v == 0 {
		v = proto.Version
	}
	// hello with a different version: bypass Marshal validation by raw JSON
	if v != proto.Version {
		b := []byte(`{"type":"hello","proto_version":99}`)
		proto.WriteFrame(ctl, b)
		time.Sleep(50 * time.Millisecond)
		return
	}
	sh.send(&proto.Hello{ProtoVersion: proto.Version})
	go sh.acceptStreams()
	for {
		msg, err := proto.ReadMsg(ctl)
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *proto.Spawn:
			if sh.onSpawn != nil && sh.onSpawn(sh, m) {
				continue
			}
			c := &fakeChild{sh: sh, id: m.ID, kind: m.Kind, argv: m.Argv, streams: map[string]*yamux.Stream{},
				sigs: make(chan string, 16), resizes: make(chan [2]int, 16), closeIn: make(chan struct{}, 1)}
			sh.mu.Lock()
			sh.children[m.ID] = c
			sh.mu.Unlock()
			sh.send(&proto.Spawned{ID: m.ID})
		case *proto.Signal:
			if c := sh.child(m.ID); c != nil {
				c.sigs <- m.Sig
			}
		case *proto.Resize:
			if c := sh.child(m.ID); c != nil {
				c.resizes <- [2]int{m.Cols, m.Rows}
			}
		case *proto.CloseStdin:
			if c := sh.child(m.ID); c != nil {
				select {
				case c.closeIn <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (sh *fakeShim) child(id string) *fakeChild {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.children[id]
}

func (sh *fakeShim) acceptStreams() {
	for {
		st, err := sh.ys.AcceptStream()
		if err != nil {
			return
		}
		go func() {
			h, err := proto.ReadHeader(st)
			if err != nil {
				st.Close()
				return
			}
			c := sh.child(h.ID)
			if c == nil {
				st.Close()
				return
			}
			c.mu.Lock()
			c.streams[h.Stream] = st
			ready := len(c.streams) == len(proto.StreamsFor(c.kind)) && !c.started
			if ready {
				c.started = true
			}
			c.mu.Unlock()
			if ready {
				sc := sh.scripts[c.argv[0]]
				if sc == nil {
					c.finish(0, "")
					return
				}
				go sc(c)
			}
		}()
	}
}

// ---- test transport ---------------------------------------------------------------

type testTransport struct {
	mu       sync.Mutex
	starts   int
	handlers []func(io.ReadWriteCloser)
	conns    []net.Conn
}

func (tt *testTransport) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	h := tt.handlers[len(tt.handlers)-1]
	if tt.starts < len(tt.handlers) {
		h = tt.handlers[tt.starts]
	}
	tt.starts++
	a, b := net.Pipe()
	tt.conns = append(tt.conns, a)
	go h(b)
	return a, nil
}

func (tt *testTransport) startCount() int {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	return tt.starts
}

func goodShim(scripts map[string]childScript) func(io.ReadWriteCloser) {
	return func(rwc io.ReadWriteCloser) { (&fakeShim{scripts: scripts}).serve(rwc) }
}

func newTestMgr(t *testing.T, handlers ...func(io.ReadWriteCloser)) (*Manager, *testTransport) {
	t.Helper()
	tt := &testTransport{handlers: handlers}
	m, err := NewManager(Options{StateDir: t.TempDir(), Transport: tt, TransportName: "test",
		KillGrace: 300 * time.Millisecond, ExitDrain: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	m.spawnTimeout = 3 * time.Second
	m.helloTimeout = 3 * time.Second
	t.Cleanup(func() { m.Close() })
	return m, tt
}

func rawBigFrame(sh *fakeShim) {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 1<<20)
	sh.wmu.Lock()
	sh.ctl.Write(append(hdr[:], []byte("abcd")...))
	sh.wmu.Unlock()
}

func waitDone(t *testing.T, m *Manager, id string) {
	t.Helper()
	s, err := m.get(id)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.doneCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("session %s did not finish", id)
	}
}

func collect(t *testing.T, sub *EventSub) []Envelope {
	t.Helper()
	var out []Envelope
	timeout := time.After(10 * time.Second)
	for {
		select {
		case e, ok := <-sub.C:
			if !ok {
				return out
			}
			out = append(out, e)
		case <-timeout:
			t.Fatal("event subscription did not close")
		}
	}
}

func types(es []Envelope) []string {
	var o []string
	for _, e := range es {
		o = append(o, e.Type)
	}
	return o
}

var _ = bytes.MinRead
