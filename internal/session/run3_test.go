package session

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
	"github.com/jerrybalmer1/parallel.wire/internal/screen"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// ---- harness ------------------------------------------------------------------

// feeder is a child script driven by the test: put() writes to the output
// stream (pty or stdout), end() makes the child exit.
type feeder struct {
	feed chan []byte
	done chan struct{}
	once sync.Once
	code int
}

func newFeeder() *feeder { return &feeder{feed: make(chan []byte, 4096), done: make(chan struct{})} }

func (f *feeder) put(s string) { f.feed <- []byte(s) }
func (f *feeder) end()         { f.once.Do(func() { close(f.done) }) }

func (f *feeder) script() childScript {
	return func(c *fakeChild) {
		name := proto.StreamStdout
		if c.kind == proto.KindPTY {
			name = proto.StreamPTY
		}
		for {
			select {
			case b := <-f.feed:
				c.out(name, b)
			case <-f.done:
				for { // flush what was queued before end()
					select {
					case b := <-f.feed:
						c.out(name, b)
					default:
						c.finish(f.code, "")
						return
					}
				}
			}
		}
	}
}

func feedMgr(t *testing.T, o Options) (*Manager, *feeder) {
	t.Helper()
	f := newFeeder()
	t.Cleanup(f.end)
	m, _ := newMgrOpts(t, o, goodShim(map[string]childScript{"f": f.script()}))
	return m, f
}

func createF(t *testing.T, m *Manager, kind string, rec *RecordOptions) Info {
	t.Helper()
	p := CreateParams{Kind: kind, Argv: []string{"f"}, Record: rec}
	if kind == "pty" {
		p.Cols, p.Rows = 40, 10
	}
	info, err := m.Create(ctx5(), p)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

type wres struct {
	r   WaitResult
	err error
}

func startWait(ctx context.Context, m *Manager, p WaitParams) chan wres {
	ch := make(chan wres, 1)
	go func() {
		r, err := m.Wait(ctx, p)
		ch <- wres{r, err}
	}()
	return ch
}

func nWaiters(m *Manager, id string) int {
	s, err := m.get(id)
	if err != nil {
		return -1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.waiters)
}

func waitForWaiters(t *testing.T, m *Manager, id string, n int) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if nWaiters(m, id) == n {
			return
		}
	}
	t.Fatalf("waiters: want %d, have %d", n, nWaiters(m, id))
}

func get(t *testing.T, ch chan wres) wres {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return")
	}
	return wres{}
}

func checkHash(t *testing.T, sn *Snapshot) {
	t.Helper()
	if sn == nil || sn.Hash == "" || sn.Hash != sn.ComputeHash() {
		t.Fatalf("bad snapshot hash: %+v", sn)
	}
}

func finishFeeder(t *testing.T, m *Manager, f *feeder, id string) {
	t.Helper()
	f.end()
	waitDone(t, m, id)
}

// ---- snapshot hash --------------------------------------------------------------

func TestSnapshotHashLiveAndFromCast(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	f.put("hello\r\nworld")
	var live Snapshot
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		live, _ = m.Snapshot(info.ID)
		if len(live.Lines) > 1 && live.Lines[1] == "world" {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no output")
		}
	}
	checkHash(t, &live)
	finishFeeder(t, m, f, info.ID)
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, okShim())
	disk, err := m2.Snapshot(info.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkHash(t, &disk)
	if disk.Hash != live.Hash {
		t.Fatalf("hash differs: %s vs %s", disk.Hash, live.Hash)
	}
}

// ---- snapshot-first subscribe -----------------------------------------------------

func TestSubscribeStreamSnapshotInvalid(t *testing.T) {
	m, f := feedMgr(t, Options{})
	px := createF(t, m, "pty", nil)
	ex := createF(t, m, "exec", nil)
	if _, _, err := m.SubscribeStreamSnapshot(px.ID, "stdout"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := m.SubscribeStreamSnapshot(ex.ID, "stdout"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := m.SubscribeStreamSnapshot(ex.ID, "pty"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, _, err := m.SubscribeStreamSnapshot("nope", "pty"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	sub, sn, err := m.SubscribeStreamSnapshot(px.ID, "pty")
	if err != nil {
		t.Fatal(err)
	}
	checkHash(t, sn)
	sub.Close()
	f.end()
	waitDone(t, m, px.ID)
	// finished (in memory): closed sub, snapshot still there
	sub, sn, err = m.SubscribeStreamSnapshot(px.ID, "pty")
	if err != nil {
		t.Fatal(err)
	}
	checkHash(t, sn)
	select {
	case _, ok := <-sub.C:
		if ok {
			t.Fatal("data on a finished session's sub")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sub not closed")
	}
}

func TestSubscribeStreamSnapshotNoGapNoDup(t *testing.T) {
	const lines = 6000
	var full bytes.Buffer
	for i := 0; i < lines; i++ {
		fmt.Fprintf(&full, "%06d\r\n", i)
	}
	F := full.Bytes()
	m, f := feedMgr(t, Options{SubBuffer: 100000})
	info := createF(t, m, "pty", nil)

	type got struct {
		sn   *Snapshot
		data []byte
	}
	const subs = 25
	results := make(chan got, subs)
	var wg sync.WaitGroup
	go func() { // producer: one line per write, small pauses so subscribers land mid-stream
		for i := 0; i < lines; i++ {
			f.put(fmt.Sprintf("%06d\r\n", i))
			if i%150 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
		for len(f.feed) > 0 {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		f.end()
	}()
	for i := 0; i < subs; i++ {
		sub, sn, err := m.SubscribeStreamSnapshot(info.ID, "pty")
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			var d []byte
			for it := range sub.C {
				if it.Data == nil {
					t.Errorf("unexpected drop marker %+v", it)
				}
				d = append(d, it.Data...)
			}
			results <- got{sn, d}
		}()
		time.Sleep(2 * time.Millisecond)
	}
	wg.Wait()
	close(results)
	mid := 0
	for r := range results {
		checkHash(t, r.sn)
		p := len(F) - len(r.data)
		if p < 0 || !bytes.Equal(r.data, F[p:]) {
			t.Fatalf("stream is not a suffix of the output (len %d)", len(r.data))
		}
		if p > 0 && p < len(F) {
			mid++
		}
		scr := screen.New(40, 10)
		scr.Write(F[:p])
		want := scr.Snapshot()
		if strings.Join(want.Lines, "\n") != strings.Join(r.sn.Lines, "\n") ||
			want.CursorX != r.sn.CursorX || want.CursorY != r.sn.CursorY {
			t.Fatalf("snapshot does not match output prefix of %d bytes:\nwant %q\n got %q", p, want.Lines, r.sn.Lines)
		}
	}
	if mid == 0 {
		t.Log("warning: no subscriber landed mid-stream")
	}
}

// ---- wait: validation -----------------------------------------------------------------

func TestWaitInvalidParams(t *testing.T) {
	m, f := feedMgr(t, Options{})
	px := createF(t, m, "pty", nil)
	ex := createF(t, m, "exec", nil)
	defer f.end()
	bad := []struct {
		name string
		p    WaitParams
	}{
		{"no condition", WaitParams{Session: px.ID}},
		{"negative stable", WaitParams{Session: px.ID, StableMS: -1}},
		{"negative timeout", WaitParams{Session: px.ID, Text: "x", TimeoutMS: -5}},
		{"timeout too big", WaitParams{Session: px.ID, Text: "x", TimeoutMS: int(wire.MaxWaitTimeout.Milliseconds()) + 1}},
		{"regex too long", WaitParams{Session: px.ID, Regex: strings.Repeat("a", wire.MaxWaitRegex+1)}},
		{"regex bad", WaitParams{Session: px.ID, Regex: "(["}},
		{"exec text", WaitParams{Session: ex.ID, Text: "x"}},
		{"exec regex", WaitParams{Session: ex.ID, Regex: "x"}},
		{"exec stable", WaitParams{Session: ex.ID, StableMS: 10}},
		{"exec hash_not", WaitParams{Session: ex.ID, HashNot: "x"}},
	}
	for _, c := range bad {
		if _, err := m.Wait(ctx5(), c.p); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	if _, err := m.Wait(ctx5(), WaitParams{Session: "nope", Text: "x"}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	// regex of exactly the limit is accepted
	r, err := m.Wait(ctx5(), WaitParams{Session: px.ID, Regex: strings.Repeat("a", wire.MaxWaitRegex), TimeoutMS: 30})
	if err != nil || !r.TimedOut {
		t.Fatalf("%+v %v", r, err)
	}
	if nWaiters(m, px.ID) != 0 {
		t.Fatal("waiter leaked")
	}
}

// ---- wait: conditions -----------------------------------------------------------------

func TestWaitText(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Text: "login:", TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	f.put("booting\r\nlog")
	time.Sleep(50 * time.Millisecond)
	select {
	case r := <-ch:
		t.Fatalf("returned early: %+v", r)
	default:
	}
	f.put("in:")
	r := get(t, ch)
	if r.err != nil || !r.r.Matched || r.r.TimedOut || r.r.Condition != CondText {
		t.Fatalf("%+v", r)
	}
	checkHash(t, r.r.Snapshot)
	if nWaiters(m, info.ID) != 0 {
		t.Fatal("waiter leaked")
	}
	// already true: immediate
	r2, err := m.Wait(ctx5(), WaitParams{Session: info.ID, Text: "booting", TimeoutMS: 5000})
	if err != nil || !r2.Matched || r2.Condition != CondText {
		t.Fatalf("%+v %v", r2, err)
	}
	// text spans lines: the screen text joins lines with \n
	r3, err := m.Wait(ctx5(), WaitParams{Session: info.ID, Text: "booting\nlogin", TimeoutMS: 5000})
	if err != nil || !r3.Matched {
		t.Fatalf("%+v %v", r3, err)
	}
}

func TestWaitRegex(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Regex: `ready (\d+)ms`, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	f.put("ready soon\r\n")
	time.Sleep(30 * time.Millisecond)
	f.put("ready 42ms")
	r := get(t, ch)
	if r.err != nil || !r.r.Matched || r.r.Condition != CondRegex {
		t.Fatalf("%+v", r)
	}
	checkHash(t, r.r.Snapshot)
}

func TestWaitHashNot(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	sn, _ := m.Snapshot(info.ID)
	checkHash(t, &sn)
	// differs at once
	r, err := m.Wait(ctx5(), WaitParams{Session: info.ID, HashNot: "different", TimeoutMS: 5000})
	if err != nil || !r.Matched || r.Condition != CondHashNot {
		t.Fatalf("%+v %v", r, err)
	}
	// equal: blocks until the screen changes
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, HashNot: sn.Hash, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	time.Sleep(30 * time.Millisecond)
	select {
	case x := <-ch:
		t.Fatalf("early %+v", x)
	default:
	}
	f.put("x")
	got := get(t, ch)
	if got.err != nil || !got.r.Matched || got.r.Condition != CondHashNot || got.r.Snapshot.Hash == sn.Hash {
		t.Fatalf("%+v", got)
	}
}

func TestWaitHashNotOnResize(t *testing.T) {
	m, f := feedMgr(t, Options{})
	defer f.end()
	info := createF(t, m, "pty", nil)
	// cursor and lines do not change on resize unless the size does; use the
	// line count (rows) to change the hash.
	sn, _ := m.Snapshot(info.ID)
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, HashNot: sn.Hash, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	if err := m.Resize(info.ID, 40, 12); err != nil {
		t.Fatal(err)
	}
	r := get(t, ch)
	if r.err != nil || !r.r.Matched || r.r.Snapshot.Rows != 12 {
		t.Fatalf("%+v", r)
	}
}

func TestWaitStable(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	// quiet screen: stable after ~stable_ms from the start of the wait
	st := time.Now()
	r, err := m.Wait(ctx5(), WaitParams{Session: info.ID, StableMS: 150, TimeoutMS: 5000})
	if err != nil || !r.Matched || r.Condition != CondStable {
		t.Fatalf("%+v %v", r, err)
	}
	if d := time.Since(st); d < 140*time.Millisecond {
		t.Fatalf("stable after only %v", d)
	}
	checkHash(t, r.Snapshot)
	// a changing screen keeps resetting the timer
	st = time.Now()
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, StableMS: 300, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	for i := 0; i < 8; i++ {
		f.put(fmt.Sprintf("tick %d\r\n", i))
		time.Sleep(100 * time.Millisecond)
	}
	got := get(t, ch)
	if got.err != nil || !got.r.Matched || got.r.Condition != CondStable {
		t.Fatalf("%+v", got)
	}
	if d := time.Since(st); d < 900*time.Millisecond {
		t.Fatalf("stable fired while the screen was changing (%v)", d)
	}
	if nWaiters(m, info.ID) != 0 {
		t.Fatal("leak")
	}
}

func TestWaitExitedExecAndPty(t *testing.T) {
	for _, kind := range []string{"exec", "pty"} {
		t.Run(kind, func(t *testing.T) {
			m, f := feedMgr(t, Options{})
			info := createF(t, m, kind, nil)
			ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Exited: true, TimeoutMS: 5000})
			waitForWaiters(t, m, info.ID, 1)
			f.put("bye")
			f.end()
			r := get(t, ch)
			if r.err != nil || !r.r.Matched || r.r.Condition != CondExited || r.r.TimedOut {
				t.Fatalf("%+v", r)
			}
			if (kind == "pty") != (r.r.Snapshot != nil) {
				t.Fatalf("snapshot presence: %+v", r.r)
			}
			if kind == "pty" {
				checkHash(t, r.r.Snapshot)
			}
			waitDone(t, m, info.ID)
			// finished, still in memory
			r2, err := m.Wait(ctx5(), WaitParams{Session: info.ID, Exited: true})
			if err != nil || !r2.Matched || r2.Condition != CondExited {
				t.Fatalf("%+v %v", r2, err)
			}
			if nWaiters(m, info.ID) != 0 {
				t.Fatal("leak")
			}
		})
	}
}

func TestWaitExitedOnKill(t *testing.T) {
	m, _ := newMgrOpts(t, Options{}, okShim())
	info, err := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"hang"}, Cols: 10, Rows: 5})
	if err != nil {
		t.Fatal(err)
	}
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Exited: true, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	if err := m.Kill(info.ID, "KILL"); err != nil {
		t.Fatal(err)
	}
	r := get(t, ch)
	if r.err != nil || !r.r.Matched || r.r.Condition != CondExited {
		t.Fatalf("%+v", r)
	}
}

func TestWaitFirstConditionWinsOR(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Text: "never", Regex: "b+c", Exited: true, TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	f.put("abbbc")
	r := get(t, ch)
	if r.err != nil || r.r.Condition != CondRegex {
		t.Fatalf("%+v", r)
	}
}

func TestWaitTimeout(t *testing.T) {
	m, f := feedMgr(t, Options{})
	defer f.end()
	for _, kind := range []string{"pty", "exec"} {
		info := createF(t, m, kind, nil)
		p := WaitParams{Session: info.ID, Exited: true, TimeoutMS: 80}
		if kind == "pty" {
			p.Text = "never"
		}
		st := time.Now()
		r, err := m.Wait(ctx5(), p)
		if err != nil || r.Matched || !r.TimedOut || r.Condition != "" {
			t.Fatalf("%s: %+v %v", kind, r, err)
		}
		if d := time.Since(st); d < 70*time.Millisecond || d > 3*time.Second {
			t.Fatalf("took %v", d)
		}
		if (kind == "pty") != (r.Snapshot != nil) {
			t.Fatalf("%s snapshot: %+v", kind, r.Snapshot)
		}
		if r.Snapshot != nil {
			checkHash(t, r.Snapshot)
		}
		if nWaiters(m, info.ID) != 0 {
			t.Fatal("leak")
		}
	}
}

func TestWaitEndedWithoutMatch(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Text: "never", TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	f.put("something else")
	f.end()
	r := get(t, ch)
	if r.err != nil || r.r.Matched || r.r.TimedOut || r.r.Condition != "" {
		t.Fatalf("%+v", r)
	}
	checkHash(t, r.r.Snapshot)
	if r.r.Snapshot.Lines[0] != "something else" {
		t.Fatalf("%q", r.r.Snapshot.Lines)
	}
	// final output delivered during drain is evaluated before ending
	m2, f2 := feedMgr(t, Options{})
	i2 := createF(t, m2, "pty", nil)
	ch = startWait(ctx5(), m2, WaitParams{Session: i2.ID, Text: "last words", TimeoutMS: 5000})
	waitForWaiters(t, m2, i2.ID, 1)
	f2.put("last words")
	f2.end()
	if r := get(t, ch); r.err != nil || !r.r.Matched {
		t.Fatalf("%+v", r)
	}
	// exec session, stdout-ish condition impossible; exit without exited
	// requested cannot happen for exec (a condition needs exited). Finished
	// session and no match for a pty wait on a finished one:
	r3, err := m.Wait(ctx5(), WaitParams{Session: info.ID, Text: "nope"})
	if err != nil || r3.Matched || r3.TimedOut {
		t.Fatalf("%+v %v", r3, err)
	}
}

func TestWaitContextCancel(t *testing.T) {
	m, f := feedMgr(t, Options{})
	defer f.end()
	info := createF(t, m, "pty", nil)
	ctx, cancel := context.WithCancel(context.Background())
	ch := startWait(ctx, m, WaitParams{Session: info.ID, Text: "never", TimeoutMS: 60000})
	waitForWaiters(t, m, info.ID, 1)
	cancel()
	r := get(t, ch)
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("%+v", r)
	}
	waitForWaiters(t, m, info.ID, 0)
	// already-cancelled context with an unmet condition
	if _, err := m.Wait(ctx, WaitParams{Session: info.ID, Text: "never"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	waitForWaiters(t, m, info.ID, 0)
}

func TestWaitManyConcurrent(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	const n = 8
	var chs []chan wres
	for i := 0; i < n; i++ {
		chs = append(chs, startWait(ctx5(), m, WaitParams{Session: info.ID, Text: fmt.Sprintf("tok%d", i), TimeoutMS: 5000}))
	}
	waitForWaiters(t, m, info.ID, n)
	for i := 0; i < n; i++ {
		f.put(fmt.Sprintf("tok%d\r\n", i))
	}
	for _, ch := range chs {
		if r := get(t, ch); r.err != nil || !r.r.Matched {
			t.Fatalf("%+v", r)
		}
	}
	waitForWaiters(t, m, info.ID, 0)
	finishFeeder(t, m, f, info.ID)
}

func TestWaitNoWaitersNoWork(t *testing.T) {
	// evalWaitersLocked must be a no-op without waiters (nothing allocated or
	// computed); here: it simply must not panic on a session without screen.
	s := &sess{}
	s.evalWaitersLocked()
}

func TestWaitCloseDoesNotHang(t *testing.T) {
	m, f := feedMgr(t, Options{})
	defer f.end()
	info := createF(t, m, "pty", nil)
	px := startWait(ctx5(), m, WaitParams{Session: info.ID, Text: "never", TimeoutMS: 60000})
	ex := startWait(ctx5(), m, WaitParams{Session: info.ID, Exited: true, TimeoutMS: 60000})
	waitForWaiters(t, m, info.ID, 2)
	done := make(chan struct{})
	go func() { m.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung")
	}
	for _, ch := range []chan wres{px, ex} {
		r := get(t, ch)
		if r.err != nil && !errors.Is(r.err, ErrClosed) {
			t.Fatalf("%+v", r)
		}
		if r.err == nil && r.r.TimedOut {
			t.Fatalf("%+v", r)
		}
	}
	if _, err := m.Wait(ctx5(), WaitParams{Session: info.ID, Exited: true}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestWaitFinishedOnDisk(t *testing.T) {
	m, f := feedMgr(t, Options{})
	px := createF(t, m, "pty", nil)
	f.put("hello disk\r\nline two")
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if sn, _ := m.Snapshot(px.ID); len(sn.Lines) > 1 && sn.Lines[1] == "line two" {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no output")
		}
	}
	finishFeeder(t, m, f, px.ID)
	f2 := newFeeder()
	t.Cleanup(f2.end)
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, goodShim(map[string]childScript{"f": f2.script()}))
	if nWaiters(m2, px.ID) != -1 {
		t.Fatal("session should only be on disk")
	}
	r, err := m2.Wait(ctx5(), WaitParams{Session: px.ID, Text: "hello disk"})
	if err != nil || !r.Matched || r.Condition != CondText {
		t.Fatalf("%+v %v", r, err)
	}
	checkHash(t, r.Snapshot)
	r, err = m2.Wait(ctx5(), WaitParams{Session: px.ID, Regex: "line t[wo]+"})
	if err != nil || !r.Matched || r.Condition != CondRegex {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = m2.Wait(ctx5(), WaitParams{Session: px.ID, Text: "absent"})
	if err != nil || r.Matched || r.TimedOut {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = m2.Wait(ctx5(), WaitParams{Session: px.ID, Exited: true})
	if err != nil || !r.Matched || r.Condition != CondExited {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = m2.Wait(ctx5(), WaitParams{Session: px.ID, HashNot: r.Snapshot.Hash, Exited: true})
	if err != nil || r.Condition != CondExited {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestWaitFinishedExecOnDisk(t *testing.T) {
	m, f := feedMgr(t, Options{})
	ex := createF(t, m, "exec", nil)
	finishFeeder(t, m, f, ex.ID)
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, okShim())
	r, err := m2.Wait(ctx5(), WaitParams{Session: ex.ID, Exited: true})
	if err != nil || !r.Matched || r.Condition != CondExited || r.Snapshot != nil {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err := m2.Wait(ctx5(), WaitParams{Session: ex.ID, Text: "x"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestWaitEvictedFromMemoryUsesCast(t *testing.T) {
	m, f := feedMgr(t, Options{MaxFinished: 1})
	a := createF(t, m, "pty", nil)
	f.put("evicted text")
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if sn, _ := m.Snapshot(a.ID); len(sn.Lines) > 0 && sn.Lines[0] == "evicted text" {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no output")
		}
	}
	finishFeeder(t, m, f, a.ID)
	f2 := newFeeder()
	t.Cleanup(f2.end)
	m.o.Transport.(*testTransport).handlers = append(m.o.Transport.(*testTransport).handlers, goodShim(map[string]childScript{"f": f2.script()}))
	// a second finished session evicts the first
	b, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"f"}})
	if err != nil {
		t.Fatal(err)
	}
	f.end()
	waitDone(t, m, b.ID)
	if memCount(m) != 1 {
		t.Fatalf("memCount %d", memCount(m))
	}
	r, err := m.Wait(ctx5(), WaitParams{Session: a.ID, Text: "evicted text"})
	if err != nil || !r.Matched {
		t.Fatalf("%+v %v", r, err)
	}
}

// ---- wait: leaks ---------------------------------------------------------------------

func TestWaitNoGoroutineLeak(t *testing.T) {
	time.Sleep(100 * time.Millisecond)
	before := runtime.NumGoroutine()
	f := newFeeder()
	m, _ := newMgrOpts(t, Options{}, goodShim(map[string]childScript{"f": f.script()}))
	info, err := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"f"}, Cols: 20, Rows: 5})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		switch i % 4 {
		case 0:
			m.Wait(ctx, WaitParams{Session: info.ID, Text: "zzz", StableMS: 20, TimeoutMS: 15})
		case 1:
			ch := startWait(ctx, m, WaitParams{Session: info.ID, Regex: "q+", StableMS: 5000, TimeoutMS: 60000})
			waitForWaiters(t, m, info.ID, 1)
			cancel()
			<-ch
		case 2:
			f.put("k")
			m.Wait(ctx, WaitParams{Session: info.ID, StableMS: 10, TimeoutMS: 1000})
		case 3:
			m.Wait(ctx, WaitParams{Session: info.ID, HashNot: "x"})
		}
		cancel()
	}
	if n := nWaiters(m, info.ID); n != 0 {
		t.Fatalf("waiters left: %d", n)
	}
	f.end()
	waitDone(t, m, info.ID)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+1 {
		buf := make([]byte, 1<<16)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf("goroutines before=%d after=%d\n%s", before, n, buf)
	}
}

// ---- start_timeout --------------------------------------------------------------------

func TestPausedNeverStartedEndsWithStartTimeout(t *testing.T) {
	m, _ := newMgrOpts(t, Options{}, okShim())
	m.startTimeout = 150 * time.Millisecond
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}, Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, info.ID)
	sub, err := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	evs := collect(t, sub)
	if len(evs) < 2 || evs[len(evs)-1].Type != EvSessionKilled {
		t.Fatalf("%v", types(evs))
	}
	if r := killedReason(t, evs[len(evs)-1]); r != "start_timeout" {
		t.Fatalf("reason %q", r)
	}
	if in, _ := m.Get(info.ID); in.State != StateKilled {
		t.Fatalf("%+v", in)
	}
	if err := m.Start(info.ID); err == nil {
		t.Fatal("Start after timeout must fail")
	}
}

// ---- recording options --------------------------------------------------------------------

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func readCast(t *testing.T, path string) (hdr map[string]any, evs [][3]any) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	sc.Scan()
	if err := json.Unmarshal(sc.Bytes(), &hdr); err != nil {
		t.Fatal(err)
	}
	for sc.Scan() {
		var ev [3]any
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
			t.Fatalf("%q: %v", sc.Bytes(), err)
		}
		evs = append(evs, ev)
	}
	return
}

func castKinds(evs [][3]any, kind string) string {
	var b strings.Builder
	for _, e := range evs {
		if e[1] == kind {
			b.WriteString(e[2].(string))
		}
	}
	return b.String()
}

func metaRecord(t *testing.T, m *Manager, id string) Recorded {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(sessDir(m, id), MetaFile))
	if err != nil {
		t.Fatal(err)
	}
	var in Info
	if err := json.Unmarshal(b, &in); err != nil || in.Record == nil {
		t.Fatalf("meta %s: %v", b, err)
	}
	return *in.Record
}

func TestRecordDefaultsExec(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "exec", nil)
	if info.Record == nil || *info.Record != wire.DefaultRecorded() {
		t.Fatalf("%+v", info.Record)
	}
	f.put("out")
	m.Input(info.ID, []byte("not recorded"))
	finishFeeder(t, m, f, info.ID)
	d := sessDir(m, info.ID)
	for _, n := range []string{"stdout.log", "stdout.log.idx", "stderr.log", "stderr.log.idx", record.EventsFile, MetaFile} {
		if !exists(filepath.Join(d, n)) {
			t.Errorf("missing %s", n)
		}
	}
	for _, n := range []string{record.StdinFile, record.StdinFile + ".idx", record.CastFile} {
		if exists(filepath.Join(d, n)) {
			t.Errorf("unexpected %s", n)
		}
	}
	if r := metaRecord(t, m, info.ID); r != wire.DefaultRecorded() {
		t.Fatalf("%+v", r)
	}
	got, _ := m.Get(info.ID)
	if got.Record == nil || *got.Record != wire.DefaultRecorded() {
		t.Fatalf("%+v", got.Record)
	}
}

func TestRecordExecOutputOff(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "exec", &RecordOptions{Output: wire.Bool(false)})
	sub, err := m.SubscribeStream(info.ID, "stdout")
	if err != nil {
		t.Fatal(err)
	}
	f.put("live data")
	f.end()
	var got []byte
	for it := range sub.C {
		got = append(got, it.Data...)
	}
	if string(got) != "live data" {
		t.Fatalf("%q", got)
	}
	waitDone(t, m, info.ID)
	d := sessDir(m, info.ID)
	for _, n := range []string{"stdout.log", "stdout.log.idx", "stderr.log", "stderr.log.idx", record.StdinFile} {
		if exists(filepath.Join(d, n)) {
			t.Errorf("unexpected %s", n)
		}
	}
	if !exists(filepath.Join(d, record.EventsFile)) {
		t.Error("events missing")
	}
	if r := metaRecord(t, m, info.ID); r != (Recorded{Output: false, Input: false, Events: true}) {
		t.Fatalf("%+v", r)
	}
}

func TestRecordExecInput(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "exec", &RecordOptions{Input: wire.Bool(true)})
	if err := m.Input(info.ID, []byte("ab")); err != nil {
		t.Fatal(err)
	}
	if err := m.Input(info.ID, []byte("cde")); err != nil {
		t.Fatal(err)
	}
	finishFeeder(t, m, f, info.ID)
	d := sessDir(m, info.ID)
	if got := readFile(t, filepath.Join(d, record.StdinFile)); got != "abcde" {
		t.Fatalf("%q", got)
	}
	idx, err := record.ReadIdx(filepath.Join(d, record.StdinFile+record.IdxSuffix))
	if err != nil || len(idx) != 2 || idx[0].Offset != 0 || idx[1].Offset != 2 || idx[0].TimeNano == 0 {
		t.Fatalf("%+v %v", idx, err)
	}
	if !exists(filepath.Join(d, "stdout.log")) {
		t.Fatal("output default still on")
	}
	if r := metaRecord(t, m, info.ID); r != (Recorded{Output: true, Input: true, Events: true}) {
		t.Fatalf("%+v", r)
	}
}

func TestRecordPtyInputInCast(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", &RecordOptions{Input: wire.Bool(true)})
	f.put("out1")
	m.Input(info.ID, []byte("ls\r"))
	m.Input(info.ID, []byte("é"))
	if err := m.Resize(info.ID, 50, 12); err != nil {
		t.Fatal(err)
	}
	finishFeeder(t, m, f, info.ID)
	hdr, evs := readCast(t, filepath.Join(sessDir(m, info.ID), record.CastFile))
	if hdr["version"].(float64) != 2 {
		t.Fatal(hdr)
	}
	if got := castKinds(evs, "i"); got != "ls\ré" {
		t.Fatalf("i = %q", got)
	}
	if got := castKinds(evs, "o"); got != "out1" {
		t.Fatalf("o = %q", got)
	}
	if got := castKinds(evs, "r"); got != "50x12" {
		t.Fatalf("r = %q", got)
	}
}

func TestRecordPtyInputOffByDefault(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", nil)
	m.Input(info.ID, []byte("secret"))
	finishFeeder(t, m, f, info.ID)
	_, evs := readCast(t, filepath.Join(sessDir(m, info.ID), record.CastFile))
	if got := castKinds(evs, "i"); got != "" {
		t.Fatalf("input recorded: %q", got)
	}
}

func TestRecordPtyOutputOffKeepsScreenAndWait(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", &RecordOptions{Output: wire.Bool(false)})
	sub, _ := m.SubscribeStream(info.ID, "pty")
	ch := startWait(ctx5(), m, WaitParams{Session: info.ID, Text: "visible", TimeoutMS: 5000})
	waitForWaiters(t, m, info.ID, 1)
	f.put("visible")
	if r := get(t, ch); r.err != nil || !r.r.Matched {
		t.Fatalf("%+v", r)
	}
	sn, err := m.Snapshot(info.ID)
	if err != nil || sn.Lines[0] != "visible" {
		t.Fatalf("%+v %v", sn, err)
	}
	it := <-sub.C
	if string(it.Data) != "visible" {
		t.Fatalf("%q", it.Data)
	}
	finishFeeder(t, m, f, info.ID)
	d := sessDir(m, info.ID)
	if exists(filepath.Join(d, record.CastFile)) {
		t.Fatal("pty.cast must not exist with output and input off")
	}
	if !exists(filepath.Join(d, MetaFile)) || !exists(filepath.Join(d, record.EventsFile)) {
		t.Fatal("meta/events missing")
	}
	// still in memory: snapshot works from the screen
	if _, err := m.Snapshot(info.ID); err != nil {
		t.Fatal(err)
	}
	// from disk: not recorded
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, okShim())
	if _, err := m2.Snapshot(info.ID); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("snapshot: %v", err)
	}
	if _, err := m2.Wait(ctx5(), WaitParams{Session: info.ID, Text: "visible"}); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("wait: %v", err)
	}
	// wait for exited on a pty that was not recorded: also not recorded (it
	// needs the screen of a finished session only for pty sessions)
	if _, err := m2.Wait(ctx5(), WaitParams{Session: info.ID, Exited: true}); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("wait exited: %v", err)
	}
}

func TestRecordPtyInputOnlyCast(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "pty", &RecordOptions{Output: wire.Bool(false), Input: wire.Bool(true)})
	f.put("out must not be recorded")
	m.Input(info.ID, []byte("typed"))
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if sn, _ := m.Snapshot(info.ID); sn.Lines[0] != "" {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no output")
		}
	}
	finishFeeder(t, m, f, info.ID)
	_, evs := readCast(t, filepath.Join(sessDir(m, info.ID), record.CastFile))
	if castKinds(evs, "o") != "" || castKinds(evs, "i") != "typed" {
		t.Fatalf("%v", evs)
	}
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, okShim())
	if _, err := m2.Snapshot(info.ID); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("%v", err)
	}
}

func TestRecordBothOffPtyNoFiles(t *testing.T) {
	m, f := feedMgr(t, Options{})
	rec := &RecordOptions{Output: wire.Bool(false), Input: wire.Bool(false), Events: wire.Bool(false)}
	info := createF(t, m, "pty", rec)
	m.Input(info.ID, []byte("x"))
	if err := m.Resize(info.ID, 30, 8); err != nil {
		t.Fatal(err)
	}
	f.put("abc")
	finishFeeder(t, m, f, info.ID)
	ents, _ := os.ReadDir(sessDir(m, info.ID))
	if len(ents) != 1 || ents[0].Name() != MetaFile {
		t.Fatalf("%v", ents)
	}
}

func TestRecordBothOffExecNoFiles(t *testing.T) {
	m, f := feedMgr(t, Options{})
	rec := &RecordOptions{Output: wire.Bool(false), Input: wire.Bool(false), Events: wire.Bool(false)}
	info := createF(t, m, "exec", rec)
	m.Input(info.ID, []byte("x"))
	f.put("abc")
	finishFeeder(t, m, f, info.ID)
	ents, _ := os.ReadDir(sessDir(m, info.ID))
	if len(ents) != 1 || ents[0].Name() != MetaFile {
		t.Fatalf("%v", ents)
	}
	if in, _ := m.Get(info.ID); in.State != StateExited {
		t.Fatalf("%+v", in)
	}
}

func TestRecordEventsOff(t *testing.T) {
	m, f := feedMgr(t, Options{})
	info := createF(t, m, "exec", &RecordOptions{Events: wire.Bool(false)})
	live, err := m.SubscribeEvents(info.ID, EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	// replay is refused for a live session
	if _, err := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1}); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("live replay: %v", err)
	}
	f.put("x")
	finishFeeder(t, m, f, info.ID)
	evs := collect(t, live)
	if len(evs) == 0 || evs[len(evs)-1].Type != EvSessionExited {
		t.Fatalf("%v", types(evs))
	}
	for i := 1; i < len(evs); i++ {
		if evs[i].Seq != evs[i-1].Seq+1 {
			t.Fatalf("seq not counting: %+v", evs)
		}
	}
	if exists(filepath.Join(sessDir(m, info.ID), record.EventsFile)) {
		t.Fatal("events.ndjson must not exist")
	}
	// finished, in memory
	if _, err := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1}); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("finished replay: %v", err)
	}
	if s, err := m.SubscribeEvents(info.ID, EventFilter{}); err != nil {
		t.Fatal(err)
	} else {
		collect(t, s) // closed at once, no events
	}
	// disk fallback
	m2, _ := newMgrOpts(t, Options{StateDir: m.o.StateDir}, okShim())
	if _, err := m2.SubscribeEvents(info.ID, EventFilter{FromSeq: 1}); !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("disk replay: %v", err)
	}
	if s, err := m2.SubscribeEvents(info.ID, EventFilter{}); err != nil {
		t.Fatal(err)
	} else if len(collect(t, s)) != 0 {
		t.Fatal("events from nowhere")
	}
	if exists(filepath.Join(sessDir(m, info.ID), record.EventsFile)) {
		t.Fatal("events.ndjson created by a replay attempt")
	}
}

func TestRecordEventsOffCloseOut(t *testing.T) {
	state := t.TempDir()
	dir := filepath.Join(state, "sessions", "dead0001")
	rec := Recorded{Output: true, Events: false}
	mkMeta(t, dir, Info{ID: "dead0001", Kind: "exec", State: StateRunning, Transport: "test", Started: time.Now().UTC(), Record: &rec})
	dir2 := filepath.Join(state, "sessions", "dead0002")
	rec2 := Recorded{Output: true, Events: true}
	mkMeta(t, dir2, Info{ID: "dead0002", Kind: "exec", State: StateRunning, Transport: "test", Started: time.Now().UTC(), Record: &rec2})
	m, _ := newMgrOpts(t, Options{StateDir: state}, okShim())
	in, err := m.Get("dead0001")
	if err != nil || in.State != StateKilled || in.Ended.IsZero() || in.Record == nil || in.Record.Events {
		t.Fatalf("%+v %v", in, err)
	}
	if exists(filepath.Join(dir, record.EventsFile)) {
		t.Fatal("events.ndjson created for a session that never recorded events")
	}
	if !exists(filepath.Join(dir2, record.EventsFile)) {
		t.Fatal("events.ndjson missing for a recorded session")
	}
	if _, err := m.SubscribeEvents("dead0001", EventFilter{FromSeq: 1}); !errors.Is(err, ErrNotRecorded) {
		t.Fatal(err)
	}
}

func TestOldMetaWithoutRecordMeansDefaults(t *testing.T) {
	state := t.TempDir()
	dir := filepath.Join(state, "sessions", "old00001")
	mkMeta(t, dir, Info{ID: "old00001", Kind: "exec", State: StateExited, Transport: "test", Started: time.Now().UTC()})
	if err := os.WriteFile(filepath.Join(dir, record.EventsFile), []byte(`{"seq":1,"ts":"2020-01-01T00:00:00Z","origin":"daemon","type":"session.started"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, MetaFile))
	if strings.Contains(string(b), `"record"`) {
		t.Fatal("test meta must not carry record")
	}
	m, _ := newMgrOpts(t, Options{StateDir: state}, okShim())
	in, err := m.Get("old00001")
	if err != nil || in.Record == nil || *in.Record != wire.DefaultRecorded() {
		t.Fatalf("%+v %v", in, err)
	}
	s, err := m.SubscribeEvents("old00001", EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if evs := collect(t, s); len(evs) != 1 {
		t.Fatalf("%v", evs)
	}
}

func TestRecordDaemonDefaultsAndOverride(t *testing.T) {
	f := newFeeder()
	t.Cleanup(f.end)
	m, _ := newMgrOpts(t, Options{Record: RecordOptions{Output: wire.Bool(false), Input: wire.Bool(true)}},
		goodShim(map[string]childScript{"f": f.script()}))
	a, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"f"}})
	if err != nil {
		t.Fatal(err)
	}
	if *a.Record != (Recorded{Output: false, Input: true, Events: true}) {
		t.Fatalf("%+v", a.Record)
	}
	b, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"f"}, Record: &RecordOptions{Output: wire.Bool(true), Events: wire.Bool(false)}})
	if err != nil {
		t.Fatal(err)
	}
	if *b.Record != (Recorded{Output: true, Input: true, Events: false}) {
		t.Fatalf("%+v", b.Record)
	}
	if r := metaRecord(t, m, b.ID); r != *b.Record {
		t.Fatalf("%+v", r)
	}
}

// Recording for a session that fails to spawn still writes meta.json.
func TestRecordMetaWrittenWithEverythingOff(t *testing.T) {
	m, _ := newMgrOpts(t, Options{}, okShim())
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ok"},
		Record: &RecordOptions{Output: wire.Bool(false), Events: wire.Bool(false)}})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, info.ID)
	if r := metaRecord(t, m, info.ID); r != (Recorded{}) {
		t.Fatalf("%+v", r)
	}
}
