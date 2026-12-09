package attach

import (
	"bytes"
	"context"
	"io"
	"net"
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

type fakeSvc struct {
	mu      sync.Mutex
	input   []byte
	resizes [][2]int
	stream  chan session.StreamItem
	snap    *session.Snapshot
	order   []string // "resize" / "subscribe" in call order
}

func (f *fakeSvc) Create(context.Context, session.CreateParams) (session.Info, error) {
	return session.Info{}, nil
}
func (f *fakeSvc) List(session.ListOptions) []session.Info   { return nil }
func (f *fakeSvc) Get(string) (session.Info, error)          { return session.Info{}, session.ErrNotFound }
func (f *fakeSvc) Kill(string, string) error                 { return nil }
func (f *fakeSvc) CloseStdin(string) error                   { return nil }
func (f *fakeSvc) Snapshot(string) (session.Snapshot, error) { return session.Snapshot{}, nil }
func (f *fakeSvc) Close() error                              { return nil }
func (f *fakeSvc) Input(_ string, d []byte) error {
	f.mu.Lock()
	f.input = append(f.input, d...)
	f.mu.Unlock()
	return nil
}
func (f *fakeSvc) Resize(_ string, c, r int) error {
	f.mu.Lock()
	f.resizes = append(f.resizes, [2]int{c, r})
	f.order = append(f.order, "resize")
	f.mu.Unlock()
	return nil
}
func (f *fakeSvc) SubscribeStream(string, string) (*session.StreamSub, error) {
	return &session.StreamSub{C: f.stream, Close: func() {}}, nil
}
func (f *fakeSvc) SubscribeStreamSnapshot(string, string) (*session.StreamSub, *session.Snapshot, error) {
	f.mu.Lock()
	f.order = append(f.order, "subscribe")
	snap := f.snap
	f.mu.Unlock()
	if snap == nil {
		snap = &session.Snapshot{Cols: 80, Rows: 24}
	}
	return &session.StreamSub{C: f.stream, Close: func() {}}, snap, nil
}
func (f *fakeSvc) Wait(context.Context, session.WaitParams) (session.WaitResult, error) {
	return session.WaitResult{}, session.ErrInvalid
}
func (f *fakeSvc) SubscribeEvents(string, session.EventFilter) (*session.EventSub, error) {
	return nil, session.ErrInvalid
}
func (f *fakeSvc) snapshot() ([]byte, [][2]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.input...), append([][2]int(nil), f.resizes...)
}

type fakeTerm struct {
	mu       sync.Mutex
	tty      bool
	cols     int
	restored int
	raw      bool
}

func (t *fakeTerm) IsTerminal() bool { return t.tty }
func (t *fakeTerm) MakeRaw() (func() error, error) {
	t.mu.Lock()
	t.raw = true
	t.mu.Unlock()
	return func() error { t.mu.Lock(); t.restored++; t.raw = false; t.mu.Unlock(); return nil }, nil
}
func (t *fakeTerm) Size() (int, int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cols, 24, nil
}
func (t *fakeTerm) setCols(c int)      { t.mu.Lock(); t.cols = c; t.mu.Unlock() }
func (t *fakeTerm) restoredCount() int { t.mu.Lock(); defer t.mu.Unlock(); return t.restored }

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuf) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func env(t *testing.T) (*fakeSvc, *wire.Client) {
	dir, _ := os.MkdirTemp("", "at")
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "w.sock")
	ln, err := api.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeSvc{stream: make(chan session.StreamItem, 16)}
	srv := api.NewServer(f, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Serve(ctx, ln)
	t.Cleanup(cancel)
	c, err := wire.Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = net.ErrClosed
	return f, c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 300; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestNotTerminal(t *testing.T) {
	_, c := env(t)
	err := Run(context.Background(), c, "s1", Options{Terminal: &fakeTerm{}, Stdin: &bytes.Buffer{}, Stdout: io.Discard})
	if err != ErrNotTerminal {
		t.Fatal(err)
	}
}

func TestDetachInputResizeOutput(t *testing.T) {
	f, c := env(t)
	tm := &fakeTerm{tty: true, cols: 100}
	pr, pw := io.Pipe()
	out := &lockedBuf{}
	res := make(chan error, 1)
	go func() {
		res <- Run(context.Background(), c, "s1", Options{Stdin: pr, Stdout: out, Terminal: tm, PollInterval: 10 * time.Millisecond})
	}()
	f.stream <- session.StreamItem{Data: []byte("hello\x1b[1m")}
	waitFor(t, "output", func() bool { return out.String() == string(Repaint(&wire.Snapshot{Cols: 80, Rows: 24}))+"hello\x1b[1m" })
	waitFor(t, "initial resize", func() bool { _, r := f.snapshot(); return len(r) == 1 && r[0] == [2]int{100, 24} })
	tm.setCols(120)
	waitFor(t, "resize", func() bool { _, r := f.snapshot(); return len(r) == 2 && r[1] == [2]int{120, 24} })
	pw.Write([]byte("ls\r"))
	waitFor(t, "input", func() bool { i, _ := f.snapshot(); return string(i) == "ls\r" })
	// bytes after detach key are not forwarded
	pw.Write([]byte("ab\x1dcd"))
	select {
	case err := <-res:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no detach")
	}
	if i, _ := f.snapshot(); string(i) != "ls\rab" {
		t.Fatalf("input %q", i)
	}
	if tm.restoredCount() != 1 || tm.raw {
		t.Fatal("terminal not restored exactly once")
	}
}

func TestCustomDetachKey(t *testing.T) {
	_, c := env(t)
	tm := &fakeTerm{tty: true, cols: 80}
	pr, pw := io.Pipe()
	res := make(chan error, 1)
	go func() {
		res <- Run(context.Background(), c, "s1", Options{Stdin: pr, Stdout: io.Discard, Terminal: tm, DetachKey: 0x11})
	}()
	pw.Write([]byte{0x11})
	if err := <-res; err != nil {
		t.Fatal(err)
	}
}

func TestSessionExit(t *testing.T) {
	f, c := env(t)
	tm := &fakeTerm{tty: true, cols: 80}
	pr, _ := io.Pipe()
	out := &lockedBuf{}
	res := make(chan error, 1)
	go func() { res <- Run(context.Background(), c, "s1", Options{Stdin: pr, Stdout: out, Terminal: tm}) }()
	f.stream <- session.StreamItem{Data: []byte("bye")}
	close(f.stream)
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	if s := out.String(); !bytes.Contains([]byte(s), []byte("[session exited]")) || !strings.Contains(s, "bye") {
		t.Fatalf("out %q", s)
	}
	if tm.restoredCount() != 1 {
		t.Fatal("not restored")
	}
}

func TestContextCancelRestores(t *testing.T) {
	_, c := env(t)
	tm := &fakeTerm{tty: true, cols: 80}
	pr, _ := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- Run(ctx, c, "s1", Options{Stdin: pr, Stdout: io.Discard, Terminal: tm}) }()
	waitFor(t, "raw", func() bool { tm.mu.Lock(); defer tm.mu.Unlock(); return tm.raw })
	cancel()
	if err := <-res; err != context.Canceled {
		t.Fatal(err)
	}
	if tm.restoredCount() != 1 {
		t.Fatal("not restored")
	}
}

func TestRepaint(t *testing.T) {
	if Repaint(nil) != nil {
		t.Fatal("nil snapshot")
	}
	got := string(Repaint(&wire.Snapshot{Cols: 10, Rows: 3, CursorX: 4, CursorY: 1, Lines: []string{"one", "", "th\x1bree"}}))
	want := "\x1b[2J\x1b[H" + "one\r\n\r\nthree" + "\x1b[2;5H"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	// only as many rows as the snapshot has
	if got := string(Repaint(&wire.Snapshot{Cols: 10, Rows: 2, Lines: []string{"a", "b", "extra"}})); got != "\x1b[2J\x1b[Ha\r\nb\x1b[1;1H" {
		t.Fatalf("%q", got)
	}
	if got := string(Repaint(&wire.Snapshot{})); got != "\x1b[2J\x1b[H\x1b[1;1H" {
		t.Fatalf("%q", got)
	}
}

func TestRepaintBeforeLiveNoLossNoDup(t *testing.T) {
	f, c := env(t)
	f.snap = &session.Snapshot{Cols: 100, Rows: 2, CursorX: 3, CursorY: 1, Lines: []string{"$ ls", "ab"}}
	tm := &fakeTerm{tty: true, cols: 100}
	pr, _ := io.Pipe()
	out := &lockedBuf{}
	res := make(chan error, 1)
	// live bytes that arrive right after the snapshot, split across chunks
	for _, p := range []string{"X", "Y\x1b[0m", "Z"} {
		f.stream <- session.StreamItem{Data: []byte(p)}
	}
	close(f.stream)
	go func() { res <- Run(context.Background(), c, "s1", Options{Stdin: pr, Stdout: out, Terminal: tm}) }()
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	want := "\x1b[2J\x1b[H$ ls\r\nab\x1b[2;4H" + "XY\x1b[0mZ" + "\r\n[session exited]\r\n"
	if got := out.String(); got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	f.mu.Lock()
	order := append([]string(nil), f.order...)
	f.mu.Unlock()
	if len(order) < 2 || order[0] != "resize" || order[1] != "subscribe" {
		t.Fatalf("resize must precede the snapshot subscribe: %v", order)
	}
}
