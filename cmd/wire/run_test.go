package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/api"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// runFake is a scripted session.Service: Create returns session "r1"; the
// output/event channels are pre-filled by the test, then closed by end().
type runFake struct {
	session.Service
	mu      sync.Mutex
	created wire.CreateParams
	input   bytes.Buffer
	closed  bool
	streams map[string]chan wire.StreamItem
	events  chan wire.Envelope
	onClose func() // called on CloseStdin
}

func newRunFake() *runFake {
	return &runFake{
		streams: map[string]chan wire.StreamItem{
			wire.StreamStdout: make(chan wire.StreamItem, 16),
			wire.StreamStderr: make(chan wire.StreamItem, 16),
			wire.StreamPTY:    make(chan wire.StreamItem, 16),
		},
		events: make(chan wire.Envelope, 16),
	}
}

func (f *runFake) Create(_ context.Context, p wire.CreateParams) (wire.Info, error) {
	f.mu.Lock()
	f.created = p
	f.mu.Unlock()
	return wire.Info{ID: "r1", Kind: p.Kind, Argv: p.Argv, State: wire.StateRunning}, nil
}
func (f *runFake) Get(string) (wire.Info, error) { return wire.Info{}, session.ErrNotFound }
func (f *runFake) SubscribeStream(id, stream string) (*session.StreamSub, error) {
	return &session.StreamSub{C: f.streams[stream], Close: func() {}}, nil
}
func (f *runFake) SubscribeEvents(id string, fl wire.EventFilter) (*session.EventSub, error) {
	return &session.EventSub{C: f.events, Close: func() {}}, nil
}
func (f *runFake) Input(_ string, d []byte) error {
	f.mu.Lock()
	f.input.Write(d)
	f.mu.Unlock()
	return nil
}
func (f *runFake) CloseStdin(string) error {
	f.mu.Lock()
	f.closed = true
	cb := f.onClose
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}
func (f *runFake) inputStr() string { f.mu.Lock(); defer f.mu.Unlock(); return f.input.String() }
func (f *runFake) isClosed() bool   { f.mu.Lock(); defer f.mu.Unlock(); return f.closed }

func ev(seq uint64, typ string, data any) wire.Envelope {
	b, _ := json.Marshal(data)
	return wire.Envelope{Seq: seq, Session: "r1", Origin: wire.OriginDaemon, Type: typ, Data: b}
}

// end delivers the terminal event and closes every output stream.
func (f *runFake) end(e wire.Envelope) {
	f.events <- e
	close(f.events)
	for _, c := range f.streams {
		close(c)
	}
}

func startFake(t *testing.T, f session.Service) *wire.Client {
	t.Helper()
	dir, err := os.MkdirTemp("", "rt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "w.sock")
	ln, err := api.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	srv := api.NewServer(f, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Serve(ctx, ln)
	t.Cleanup(cancel)
	c, err := wire.Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

type sbuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *sbuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *sbuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func runOpts(stdin io.Reader) (runOptions, *sbuf, *sbuf) {
	out, errb := &sbuf{}, &sbuf{}
	return runOptions{argv: []string{"x"}, stdin: stdin, stdout: out, stderr: errb}, out, errb
}

func TestRunExitCodes(t *testing.T) {
	cases := []struct {
		name     string
		end      wire.Envelope
		code     int
		stderrIn string
	}{
		{"zero", ev(3, wire.EvSessionExited, map[string]any{"code": 0, "signal": ""}), 0, ""},
		{"seven", ev(3, wire.EvSessionExited, map[string]any{"code": 7, "signal": ""}), 7, ""},
		{"signal", ev(3, wire.EvSessionExited, map[string]any{"code": -1, "signal": "KILL"}), 1, "wire: session r1 killed by signal KILL"},
		{"killed", ev(3, wire.EvSessionKilled, map[string]any{"reason": wire.KillTimeout, "detail": "slow"}), 1, "killed by the daemon: kill_timeout (slow)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRunFake()
			f.events <- ev(1, wire.EvSessionStarted, map[string]any{})
			f.streams[wire.StreamStdout] <- wire.StreamItem{Data: []byte("out\n")}
			f.streams[wire.StreamStderr] <- wire.StreamItem{Data: []byte("err\n")}
			f.end(tc.end)
			c := startFake(t, f)
			o, out, errb := runOpts(strings.NewReader(""))
			if got := execRun(context.Background(), c, o); got != tc.code {
				t.Fatalf("exit %d, want %d; stderr %q", got, tc.code, errb.String())
			}
			if out.String() != "out\n" {
				t.Fatalf("stdout %q", out.String())
			}
			if !strings.Contains(errb.String(), "wire: session r1\n") || !strings.Contains(errb.String(), "err\n") || !strings.Contains(errb.String(), tc.stderrIn) {
				t.Fatalf("stderr %q", errb.String())
			}
			if f.created.Kind != wire.KindExec {
				t.Fatalf("kind %q", f.created.Kind)
			}
		})
	}
}

func TestRunStdinForwardedThenClosed(t *testing.T) {
	f := newRunFake()
	f.onClose = func() {
		f.streams[wire.StreamStdout] <- wire.StreamItem{Data: []byte("done")}
		f.end(ev(2, wire.EvSessionExited, map[string]any{"code": 0, "signal": ""}))
	}
	c := startFake(t, f)
	o, out, _ := runOpts(strings.NewReader("hello stdin"))
	if got := execRun(context.Background(), c, o); got != 0 {
		t.Fatalf("exit %d", got)
	}
	if f.inputStr() != "hello stdin" || !f.isClosed() || out.String() != "done" {
		t.Fatalf("input %q closed %v out %q", f.inputStr(), f.isClosed(), out.String())
	}
}

func TestRunPTY(t *testing.T) {
	f := newRunFake()
	f.streams[wire.StreamPTY] <- wire.StreamItem{Data: []byte("\x1b[1mhi")}
	f.end(ev(2, wire.EvSessionExited, map[string]any{"code": 3, "signal": ""}))
	c := startFake(t, f)
	o, out, _ := runOpts(strings.NewReader("keys"))
	o.pty, o.cols, o.rows = true, 100, 30
	if got := execRun(context.Background(), c, o); got != 3 {
		t.Fatalf("exit %d", got)
	}
	if out.String() != "\x1b[1mhi" {
		t.Fatalf("stdout %q", out.String())
	}
	if f.created.Kind != wire.KindPTY || f.created.Cols != 100 || f.created.Rows != 30 {
		t.Fatalf("create %+v", f.created)
	}
	if f.isClosed() {
		t.Fatal("pty sessions must not get close_stdin")
	}
}

func TestRunContextCancelExits130(t *testing.T) {
	f := newRunFake() // never ends
	c := startFake(t, f)
	o, _, _ := runOpts(nil)
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan int, 1)
	go func() { res <- execRun(ctx, c, o) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case got := <-res:
		if got != 130 {
			t.Fatalf("exit %d", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return")
	}
}

func TestRunUsage(t *testing.T) {
	if got := runRun(nil); got != 2 {
		t.Fatalf("no command: %d", got)
	}
	if got := runRun([]string{"--cols", "10", "--", "x"}); got != 2 {
		t.Fatalf("cols without pty: %d", got)
	}
	if got := runEvents(nil); got != 2 {
		t.Fatalf("events no session: %d", got)
	}
}

func TestStreamEventsNDJSON(t *testing.T) {
	f := newRunFake()
	f.events <- ev(1, wire.EvSessionStarted, map[string]any{"a": 1})
	f.events <- ev(2, wire.EvSessionExited, map[string]any{"code": 0, "signal": ""})
	close(f.events)
	c := startFake(t, f)
	var out bytes.Buffer
	if err := streamEvents(context.Background(), c, "r1", wire.EventFilter{FromSeq: 1}, &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines %q", lines)
	}
	for i, l := range lines {
		var e wire.Envelope
		if err := json.Unmarshal([]byte(l), &e); err != nil || e.Seq != uint64(i+1) {
			t.Fatalf("line %d %q: %v", i, l, err)
		}
		if strings.ContainsAny(l, " \t") && !strings.Contains(l, "ts") {
			t.Fatalf("not compact: %q", l)
		}
	}
	if !strings.Contains(lines[0], `"data":{"a":1}`) {
		t.Fatalf("compact data expected: %q", lines[0])
	}
}

func TestStreamEventsStopsOnCancel(t *testing.T) {
	f := newRunFake()
	c := startFake(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- streamEvents(ctx, c, "r1", wire.EventFilter{}, io.Discard) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-res; err != nil {
		t.Fatal(err)
	}
}

func TestLocalTransportProblem(t *testing.T) {
	if localTransportProblem("linux") != "" {
		t.Fatal("linux must be fine")
	}
	for _, g := range []string{"windows", "darwin"} {
		m := localTransportProblem(g)
		if !strings.Contains(m, "requires a linux host") || !strings.Contains(m, "--transport container --container NAME") {
			t.Fatalf("%s: %q", g, m)
		}
	}
}

// Start releases a paused session (the fake emits everything on demand).
func (f *runFake) Start(string) error { return nil }
