package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

type fakeSvc struct {
	mu      sync.Mutex
	inputs  [][]byte
	killed  []string
	resized [][2]int
	stream  chan session.StreamItem
	events  chan session.Envelope
	closed  chan struct{}

	waitFn func(ctx context.Context, p session.WaitParams) (session.WaitResult, error)
}

func newFake() *fakeSvc {
	return &fakeSvc{stream: make(chan session.StreamItem), events: make(chan session.Envelope), closed: make(chan struct{}, 8)}
}

func (f *fakeSvc) Create(ctx context.Context, p session.CreateParams) (session.Info, error) {
	if p.Kind == "bad" {
		return session.Info{}, fmt.Errorf("%w: kind", session.ErrInvalid)
	}
	return session.Info{ID: "s1", Kind: p.Kind, Argv: p.Argv, State: session.StateRunning, Cols: p.Cols, Rows: p.Rows}, nil
}
func (f *fakeSvc) List(session.ListOptions) []session.Info { return nil }
func (f *fakeSvc) Get(id string) (session.Info, error) {
	if id != "s1" {
		return session.Info{}, fmt.Errorf("%w: %s", session.ErrNotFound, id)
	}
	code := 3
	return session.Info{ID: "s1", Kind: wire.KindExec, State: session.StateExited, ExitCode: &code}, nil
}
func (f *fakeSvc) Kill(id, sig string) error {
	if id != "s1" {
		return fmt.Errorf("%w: %s", session.ErrNotFound, id)
	}
	f.mu.Lock()
	f.killed = append(f.killed, sig)
	f.mu.Unlock()
	return nil
}
func (f *fakeSvc) Input(id string, d []byte) error {
	if id == "boom" {
		return errors.New("boom")
	}
	f.mu.Lock()
	f.inputs = append(f.inputs, append([]byte(nil), d...))
	f.mu.Unlock()
	return nil
}
func (f *fakeSvc) CloseStdin(id string) error { return nil }
func (f *fakeSvc) Resize(id string, c, r int) error {
	f.mu.Lock()
	f.resized = append(f.resized, [2]int{c, r})
	f.mu.Unlock()
	return nil
}
func (f *fakeSvc) Snapshot(id string) (session.Snapshot, error) {
	return session.Snapshot{Cols: 2, Rows: 1, Lines: []string{"hi"}}, nil
}
func (f *fakeSvc) SubscribeStream(id, stream string) (*session.StreamSub, error) {
	if id != "s1" {
		return nil, session.ErrNotFound
	}
	return &session.StreamSub{C: f.stream, Close: func() { f.closed <- struct{}{} }}, nil
}
func (f *fakeSvc) SubscribeStreamSnapshot(id, stream string) (*session.StreamSub, *session.Snapshot, error) {
	if stream != "pty" {
		return nil, nil, fmt.Errorf("%w: snapshot needs a pty stream", session.ErrInvalid)
	}
	sub, err := f.SubscribeStream(id, stream)
	if err != nil {
		return nil, nil, err
	}
	snap := (&session.Snapshot{Cols: 2, Rows: 1, Lines: []string{"hi"}}).WithHash()
	return sub, &snap, nil
}
func (f *fakeSvc) Wait(ctx context.Context, p session.WaitParams) (session.WaitResult, error) {
	if f.waitFn != nil {
		return f.waitFn(ctx, p)
	}
	return session.WaitResult{Matched: true, Condition: "text"}, nil
}
func (f *fakeSvc) SubscribeEvents(id string, fl session.EventFilter) (*session.EventSub, error) {
	if id != "s1" {
		return nil, session.ErrNotFound
	}
	return &session.EventSub{C: f.events, Close: func() { f.closed <- struct{}{} }}, nil
}
func (f *fakeSvc) Close() error { return nil }

func setup(t *testing.T) (*fakeSvc, string, *Server) {
	t.Helper()
	dir, err := os.MkdirTemp("", "wt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "sub", "w.sock")
	ln, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	f := newFake()
	srv := NewServer(f, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	})
	return f, path, srv
}

func dial(t *testing.T, path string) *wire.Client {
	t.Helper()
	c, err := wire.Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestSocketMode(t *testing.T) {
	_, path, _ := setup(t)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" { // modes are a no-op on Windows
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("mode %v", fi.Mode().Perm())
		}
		di, _ := os.Stat(filepath.Dir(path))
		if di.Mode().Perm() != 0o700 {
			t.Fatalf("dir mode %v", di.Mode().Perm())
		}
	}
	if _, err := Listen(path); err == nil {
		t.Fatal("second Listen on live socket should fail")
	}
}

func TestStaleSocketRemoved(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	ln.Close()
	ln2, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	ln2.Close()
}

func TestRPC(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	ctx := context.Background()
	info, err := c.Create(ctx, session.CreateParams{Kind: "pty", Argv: []string{"sh"}, Cols: 80, Rows: 24})
	if err != nil || info.ID != "s1" || info.Cols != 80 {
		t.Fatalf("create %+v %v", info, err)
	}
	if _, err := c.Create(ctx, session.CreateParams{Kind: "bad"}); !errors.Is(err, session.ErrInvalid) {
		t.Fatalf("want invalid, got %v", err)
	}
	if g, err := c.Get(ctx, "s1"); err != nil || g.ID != "s1" || g.ExitCode == nil || *g.ExitCode != 3 {
		t.Fatalf("get %+v %v", g, err)
	}
	if _, err := c.Get(ctx, "nope"); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}
	l, err := c.List(ctx)
	if err != nil || l == nil || len(l) != 0 {
		t.Fatalf("list %v %v", l, err)
	}
	if err := c.Kill(ctx, "nope", ""); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("want notfound, got %v", err)
	}
	var re *wire.RPCError
	if err := c.Kill(ctx, "nope", ""); !errors.As(err, &re) || re.Code != -32001 {
		t.Fatalf("code %v", err)
	}
	if err := c.Kill(ctx, "s1", "TERM"); err != nil {
		t.Fatal(err)
	}
	if err := c.Input(ctx, "boom", []byte("x")); !errors.As(err, &re) || re.Code != -32000 || re.Message != "boom" {
		t.Fatalf("generic err %v", err)
	}
	bin := []byte{0, 1, 2, 0xff, 0xfe, '\n', '\r', 0x80}
	if err := c.Input(ctx, "s1", bin); err != nil {
		t.Fatal(err)
	}
	if err := c.Resize(ctx, "s1", 100, 30); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseStdin(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	s, err := c.Snapshot(ctx, "s1")
	if err != nil || s.Lines[0] != "hi" {
		t.Fatalf("snapshot %+v %v", s, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.inputs) != 1 || !bytes.Equal(f.inputs[0], bin) || f.killed[0] != "TERM" || f.resized[0] != [2]int{100, 30} {
		t.Fatalf("service state %+v", f)
	}
}

func TestLargeInputChunked(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	big := bytes.Repeat([]byte{0xab}, 600<<10)
	if err := c.Input(context.Background(), "s1", big); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var got []byte
	for _, in := range f.inputs {
		got = append(got, in...)
	}
	if !bytes.Equal(got, big) {
		t.Fatal("mismatch")
	}
}

func rawConn(t *testing.T, path string) (net.Conn, *bufio.Reader) {
	nc, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	nc.SetDeadline(time.Now().Add(5 * time.Second))
	return nc, bufio.NewReader(nc)
}

func TestMalformedAndUnknown(t *testing.T) {
	_, path, _ := setup(t)
	nc, br := rawConn(t, path)
	read := func() wire.Response {
		l, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var r wire.Response
		if err := json.Unmarshal(l, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	fmt.Fprintf(nc, "{not json\n")
	if r := read(); r.Error == nil || r.Error.Code != -32700 || string(r.ID) != "null" {
		t.Fatalf("%+v", r)
	}
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":7,"method":"nope"}`+"\n")
	if r := read(); r.Error == nil || r.Error.Code != -32601 || string(r.ID) != "7" {
		t.Fatalf("%+v", r)
	}
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":8,"method":"session.resize","params":{"session":"s1","cols":"x"}}`+"\n")
	if r := read(); r.Error == nil || r.Error.Code != -32602 {
		t.Fatalf("%+v", r)
	}
	// connection still alive
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":9,"method":"session.list"}`+"\n")
	if r := read(); r.Error != nil || string(r.Result) != "[]" {
		t.Fatalf("%+v", r)
	}
}

func TestOversizeLine(t *testing.T) {
	_, path, _ := setup(t)
	nc, br := rawConn(t, path)
	go func() {
		nc.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"session.input","params":{"data":"`))
		chunk := bytes.Repeat([]byte("A"), 64<<10)
		for i := 0; i < 20; i++ {
			if _, err := nc.Write(chunk); err != nil {
				return
			}
		}
	}()
	l, err := br.ReadBytes('\n')
	if err != nil || !strings.Contains(string(l), "too long") {
		t.Fatalf("got %q %v", l, err)
	}
	if _, err := br.ReadBytes('\n'); err == nil {
		t.Fatal("connection should be closed")
	}
	// server still serves others
	c, err := wire.Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.List(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestStreamSubscription(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	ctx := context.Background()
	if _, err := c.SubscribeStream(ctx, "zzz", "pty"); !errors.Is(err, session.ErrNotFound) {
		t.Fatal(err)
	}
	sub, err := c.SubscribeStream(ctx, "s1", "pty")
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte{0x1b, '[', '3', '1', 'm', 0, 0xff, '\n'}
	f.stream <- session.StreamItem{Data: payload}
	f.stream <- session.StreamItem{Dropped: 3}
	got := <-sub.C
	if !bytes.Equal(got.Data, payload) {
		t.Fatalf("%v", got)
	}
	if got := <-sub.C; got.Dropped != 3 {
		t.Fatalf("%v", got)
	}
	close(f.stream)
	select {
	case _, ok := <-sub.C:
		if ok {
			t.Fatal("expected end")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no stream.end")
	}
	sub.Close()
}

func TestEventSubscriptionAndClose(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	sub, err := c.SubscribeEvents(context.Background(), "s1", session.EventFilter{FromSeq: 1, Type: "x"})
	if err != nil {
		t.Fatal(err)
	}
	f.events <- session.Envelope{Seq: 5, Session: "s1", Type: "x", Data: json.RawMessage(`{"a":1}`)}
	ev := <-sub.C
	if ev.Seq != 5 || string(ev.Data) != `{"a":1}` {
		t.Fatalf("%+v", ev)
	}
	sub.Close()
	if _, ok := <-sub.C; ok {
		t.Fatal("C should be closed")
	}
	select {
	case <-f.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("service sub not closed on unsubscribe")
	}
}

func TestSubscriptionsDieWithConnection(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	if _, err := c.SubscribeStream(context.Background(), "s1", "pty"); err != nil {
		t.Fatal(err)
	}
	c.Close()
	select {
	case <-f.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("service sub not closed on disconnect")
	}
}

func TestSlowClientDoesNotBlockService(t *testing.T) {
	f, path, _ := setup(t)
	nc, br := rawConn(t, path)
	nc.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":1,"method":"stream.subscribe","params":{"session":"s1","stream":"pty"}}`+"\n")
	if _, err := br.ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}
	// Never read again. The fake blocks on unbuffered send if the server stalls.
	chunk := bytes.Repeat([]byte("x"), 32<<10)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 2000; i++ {
			f.stream <- session.StreamItem{Data: chunk}
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("service producer blocked by slow client")
	}
	// A second client is still served.
	c := dial(t, path)
	if _, err := c.List(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Reading now must eventually surface a dropped marker.
	sawDrop := false
	for i := 0; i < 5000 && !sawDrop; i++ {
		l, err := br.ReadBytes('\n')
		if err != nil {
			break
		}
		sawDrop = bytes.Contains(l, []byte(`"dropped"`))
	}
	if !sawDrop {
		t.Fatal("no dropped notification")
	}
}

func TestClientDisconnectFailsCalls(t *testing.T) {
	_, path, srv := setup(t)
	c := dial(t, path)
	srv.Close()
	select {
	case <-c.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("client not notified")
	}
	if _, err := c.List(context.Background()); !errors.Is(err, wire.ErrConnClosed) {
		t.Fatal(err)
	}
}

func TestConcurrentCalls(t *testing.T) {
	_, path, _ := setup(t)
	c := dial(t, path)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.Resize(context.Background(), "s1", 80, 24); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

func TestWaitBasicAndErrors(t *testing.T) {
	f, path, _ := setup(t)
	f.waitFn = func(ctx context.Context, p session.WaitParams) (session.WaitResult, error) {
		switch p.Session {
		case "nr":
			return session.WaitResult{}, fmt.Errorf("%w: no pty.cast", session.ErrNotRecorded)
		case "bad":
			return session.WaitResult{}, fmt.Errorf("%w: no condition", session.ErrInvalid)
		}
		snap := wire.Snapshot{Cols: 2, Rows: 1, Lines: []string{p.Text}}
		return session.WaitResult{Matched: true, Condition: "text", Snapshot: &snap}, nil
	}
	c := dial(t, path)
	ctx := context.Background()
	r, err := c.Wait(ctx, wire.WaitParams{Session: "s1", Text: "ok", TimeoutMS: 1000})
	if err != nil || !r.Matched || r.Condition != "text" || r.Snapshot == nil || r.Snapshot.Lines[0] != "ok" {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err := c.Wait(ctx, wire.WaitParams{Session: "nr", Exited: true}); !errors.Is(err, wire.ErrNotRecorded) {
		t.Fatalf("not recorded: %v", err)
	}
	var re *wire.RPCError
	if _, err := c.Wait(ctx, wire.WaitParams{Session: "nr"}); !errors.As(err, &re) || re.Code != -32005 {
		t.Fatalf("code %v", err)
	}
	if _, err := c.Wait(ctx, wire.WaitParams{Session: "bad"}); !errors.Is(err, wire.ErrInvalid) {
		t.Fatalf("invalid: %v", err)
	}
	// malformed params are rejected synchronously
	nc, br := rawConn(t, path)
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":3,"method":"session.wait","params":{"session":5}}`+"\n")
	l, err := br.ReadBytes('\n')
	if err != nil || !strings.Contains(string(l), "-32602") {
		t.Fatalf("%q %v", l, err)
	}
}

func TestWaitIsAsync(t *testing.T) {
	f, path, _ := setup(t)
	release := make(chan struct{})
	started := make(chan struct{})
	f.waitFn = func(ctx context.Context, p session.WaitParams) (session.WaitResult, error) {
		close(started)
		select {
		case <-release:
			return session.WaitResult{TimedOut: true}, nil
		case <-ctx.Done():
			return session.WaitResult{}, ctx.Err()
		}
	}
	c := dial(t, path)
	res := make(chan error, 1)
	go func() {
		r, err := c.Wait(context.Background(), wire.WaitParams{Session: "s1", Text: "x"})
		if err == nil && !r.TimedOut {
			err = errors.New("want timed_out")
		}
		res <- err
	}()
	<-started
	// another request on the same connection is served while the wait is pending
	if _, err := c.Get(context.Background(), "s1"); err != nil {
		t.Fatal(err)
	}
	if err := c.Resize(context.Background(), "s1", 10, 5); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-res:
		t.Fatalf("wait returned early: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-res:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("wait did not complete")
	}
}

func TestWaitCancelledOnDisconnect(t *testing.T) {
	f, path, _ := setup(t)
	started := make(chan struct{})
	cancelled := make(chan error, 1)
	f.waitFn = func(ctx context.Context, p session.WaitParams) (session.WaitResult, error) {
		close(started)
		<-ctx.Done()
		cancelled <- ctx.Err()
		return session.WaitResult{}, ctx.Err()
	}
	nc, _ := rawConn(t, path)
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":1,"method":"session.wait","params":{"session":"s1","text":"x"}}`+"\n")
	<-started
	nc.Close()
	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("wait not cancelled when the connection closed")
	}
}

func TestSnapshotSubscribeResponseBeforeData(t *testing.T) {
	f, path, _ := setup(t)
	nc, br := rawConn(t, path)
	fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":1,"method":"stream.subscribe","params":{"session":"s1","stream":"pty","snapshot":true}}`+"\n")
	// data is available the instant the subscription exists
	go func() { f.stream <- session.StreamItem{Data: []byte("live")} }()
	l, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var r wire.Response
	if err := json.Unmarshal(l, &r); err != nil || r.Error != nil {
		t.Fatalf("%q %v", l, err)
	}
	var sr wire.SubResult
	if err := json.Unmarshal(r.Result, &sr); err != nil || sr.Subscription == 0 || sr.Snapshot == nil || sr.Snapshot.Lines[0] != "hi" || sr.Snapshot.Hash == "" {
		t.Fatalf("%s %v", r.Result, err)
	}
	l, err = br.ReadBytes('\n')
	if err != nil || !strings.Contains(string(l), `"stream.data"`) {
		t.Fatalf("%q %v", l, err)
	}
}

func TestSnapshotSubscribeViaClient(t *testing.T) {
	f, path, _ := setup(t)
	c := dial(t, path)
	ctx := context.Background()
	sub, err := c.SubscribeStream(ctx, "s1", "pty", wire.StreamOptions{Snapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	if sub.Snapshot == nil || sub.Snapshot.Lines[0] != "hi" {
		t.Fatalf("%+v", sub.Snapshot)
	}
	f.stream <- session.StreamItem{Data: []byte("x")}
	if it := <-sub.C; string(it.Data) != "x" {
		t.Fatalf("%v", it)
	}
	sub.Close()
	// without the option there is no snapshot
	sub2, err := c.SubscribeStream(ctx, "s1", "pty")
	if err != nil || sub2.Snapshot != nil {
		t.Fatalf("%v %+v", err, sub2)
	}
	sub2.Close()
	// snapshot on a non-pty stream is invalid
	if _, err := c.SubscribeStream(ctx, "s1", "stdout", wire.StreamOptions{Snapshot: true}); !errors.Is(err, wire.ErrInvalid) {
		t.Fatalf("want invalid, got %v", err)
	}
}

func TestNotRecordedMapping(t *testing.T) {
	err := toRPCError(fmt.Errorf("%w: events not recorded", session.ErrNotRecorded))
	if err.Code != -32005 || !errors.Is(err, wire.ErrNotRecorded) {
		t.Fatalf("%+v", err)
	}
}
