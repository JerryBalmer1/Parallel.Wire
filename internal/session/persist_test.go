package session

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"errors"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

func newMgrOpts(t *testing.T, o Options, handlers ...func(io.ReadWriteCloser)) (*Manager, *testTransport) {
	t.Helper()
	tt := &testTransport{handlers: handlers}
	o.Transport = tt
	if o.StateDir == "" {
		o.StateDir = t.TempDir()
	}
	if o.TransportName == "" {
		o.TransportName = "test"
	}
	if o.KillGrace == 0 {
		o.KillGrace = 300 * time.Millisecond
	}
	if o.ExitDrain == 0 {
		o.ExitDrain = 500 * time.Millisecond
	}
	m, err := NewManager(o)
	if err != nil {
		t.Fatal(err)
	}
	m.spawnTimeout = 3 * time.Second
	m.helloTimeout = 3 * time.Second
	t.Cleanup(func() { m.Close() })
	return m, tt
}

func okShim() func(io.ReadWriteCloser) {
	return goodShim(map[string]childScript{
		"ok":   func(c *fakeChild) { c.out("stdout", []byte("x")); c.finish(0, "") },
		"hang": func(c *fakeChild) { <-c.sigs },
	})
}

// ---- daemon-side drain -----------------------------------------------------------

func TestDrainBigOutputAllBytesRecorded(t *testing.T) {
	h := sha256.New()
	var hmu sync.Mutex
	const total = 9 << 20
	scripts := map[string]childScript{
		"big": func(c *fakeChild) {
			chunk := make([]byte, 64<<10)
			for sent := 0; sent < total; sent += len(chunk) {
				for i := range chunk {
					chunk[i] = byte((sent + i) * 7)
				}
				hmu.Lock()
				h.Write(chunk)
				hmu.Unlock()
				c.out("stdout", chunk)
			}
			c.sh.send(&proto.Exited{ID: c.id, Code: 0}) // streams stay open
		},
	}
	// A subscriber that never reads must not slow anything down.
	m, _ := newMgrOpts(t, Options{SubBuffer: 2, ExitDrain: 400 * time.Millisecond}, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"big"}})
	if err != nil {
		t.Fatal(err)
	}
	m.SubscribeStream(info.ID, "stdout")
	waitDone(t, m, info.ID)
	b, err := os.ReadFile(filepath.Join(sessDir(m, info.ID), "stdout.log"))
	if err != nil {
		t.Fatal(err)
	}
	hmu.Lock()
	want := h.Sum(nil)
	hmu.Unlock()
	got := sha256.Sum256(b)
	if len(b) != total || !bytes.Equal(got[:], want) {
		t.Fatalf("recorded %d of %d bytes (checksum match=%v)", len(b), total, bytes.Equal(got[:], want))
	}
	if i, _ := m.Get(info.ID); i.State != StateExited {
		t.Fatalf("%+v", i)
	}
}

func TestDrainIsIdleTimeoutNotTotal(t *testing.T) {
	scripts := map[string]childScript{
		"trickle": func(c *fakeChild) {
			c.sh.send(&proto.Exited{ID: c.id, Code: 0})
			for i := 0; i < 8; i++ { // 8 x 150ms = 1.2s total, ExitDrain is 500ms
				time.Sleep(150 * time.Millisecond)
				c.out("stdout", []byte("."))
			}
		},
	}
	m, _ := newMgrOpts(t, Options{}, goodShim(scripts))
	info, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"trickle"}})
	st := time.Now()
	waitDone(t, m, info.ID)
	d := time.Since(st)
	if got := readFile(t, filepath.Join(sessDir(m, info.ID), "stdout.log")); got != "........" {
		t.Fatalf("recorded %q after %v", got, d)
	}
	if d < 1100*time.Millisecond || d > 3*time.Second {
		t.Fatalf("took %v: want ~1.2s trickle + ~ExitDrain idle", d)
	}
}

func TestDrainSilentStreamEndsWithinExitDrain(t *testing.T) {
	scripts := map[string]childScript{
		"silent": func(c *fakeChild) { c.sh.send(&proto.Exited{ID: c.id, Code: 5}) },
	}
	m, _ := newMgrOpts(t, Options{}, goodShim(scripts))
	info, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"silent"}})
	st := time.Now()
	waitDone(t, m, info.ID)
	if d := time.Since(st); d < 400*time.Millisecond || d > 2*time.Second {
		t.Fatalf("took %v", d)
	}
	if i, _ := m.Get(info.ID); i.State != StateExited || *i.ExitCode != 5 {
		t.Fatalf("%+v", i)
	}
}

// exited always wins, even when the connection dies while draining.
func TestExitedWinsOverConnectionLoss(t *testing.T) {
	scripts := map[string]childScript{
		"x": func(c *fakeChild) { c.sh.send(&proto.Exited{ID: c.id, Code: 0}) },
	}
	m, tt := newMgrOpts(t, Options{ExitDrain: 5 * time.Second}, goodShim(scripts))
	info, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"x"}})
	time.Sleep(200 * time.Millisecond)
	tt.mu.Lock()
	tt.conns[0].Close()
	tt.mu.Unlock()
	waitDone(t, m, info.ID)
	if i, _ := m.Get(info.ID); i.State != StateExited {
		t.Fatalf("%+v", i)
	}
}

func TestConnectionLossIsKilledConnectionLost(t *testing.T) {
	m, tt := newMgrOpts(t, Options{}, okShim())
	info, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	tt.mu.Lock()
	tt.conns[0].Close()
	tt.mu.Unlock()
	waitDone(t, m, info.ID)
	sub, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	evs := collect(t, sub)
	last := evs[len(evs)-1]
	if last.Type != EvSessionKilled || killedReason(t, last) != KillConnectionLost {
		t.Fatalf("%v", types(evs))
	}
}

// ---- persistence ----------------------------------------------------------------

func mkMeta(t *testing.T, dir string, in Info) {
	t.Helper()
	if err := writeMetaFile(dir, in); err != nil {
		t.Fatal(err)
	}
}

func TestRestartServesFinishedSessionsFromDisk(t *testing.T) {
	scripts := map[string]childScript{
		"ex": func(c *fakeChild) {
			c.out("stdout", []byte("out"))
			c.event(`{"type":"text","data":1}`)
			c.finish(2, "")
		},
		"pt": func(c *fakeChild) {
			c.out("pty", []byte("line1\r\n"))
			<-c.resizes
			c.out("pty", []byte("line2 after resize\r\n\x1b[31mred\x1b[0m"))
			c.finish(0, "")
		},
	}
	dir := t.TempDir()
	m1, _ := newMgrOpts(t, Options{StateDir: dir}, goodShim(scripts))
	a, err := m1.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ex"}})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, m1, a.ID)
	b, err := m1.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"pt"}, Cols: 30, Rows: 6})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sn, _ := m1.Snapshot(b.ID)
		if len(sn.Lines) > 0 && sn.Lines[0] == "line1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no output")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := m1.Resize(b.ID, 50, 8); err != nil {
		t.Fatal(err)
	}
	waitDone(t, m1, b.ID)
	wantSnap, _ := m1.Snapshot(b.ID)
	if wantSnap.Cols != 50 || wantSnap.Rows != 8 || !strings.Contains(strings.Join(wantSnap.Lines, "|"), "line2 after resize") {
		t.Fatalf("%+v", wantSnap)
	}
	wantA, _ := m1.Get(a.ID)
	wantB, _ := m1.Get(b.ID)
	sub, _ := m1.SubscribeEvents(a.ID, EventFilter{FromSeq: 1})
	wantEvs := collect(t, sub)
	m1.Close()

	m2, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	if l := m2.List(ListOptions{}); len(l) != 0 {
		t.Fatalf("default List should be memory only: %+v", l)
	}
	l := m2.List(ListOptions{All: true})
	if len(l) != 2 || l[0].ID != b.ID || l[1].ID != a.ID {
		t.Fatalf("List(All) %+v", l)
	}
	if l := m2.List(ListOptions{All: true, Limit: 1}); len(l) != 1 || l[0].ID != b.ID {
		t.Fatalf("limit %+v", l)
	}
	gotA, err := m2.Get(a.ID)
	if err != nil || !reflect.DeepEqual(gotA, wantA) {
		t.Fatalf("%v\n%+v\n%+v", err, gotA, wantA)
	}
	gotB, _ := m2.Get(b.ID)
	if !reflect.DeepEqual(gotB, wantB) || gotB.State != StateExited {
		t.Fatalf("%+v %+v", gotB, wantB)
	}
	rep, err := m2.SubscribeEvents(a.ID, EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	gotEvs := collect(t, rep)
	x, _ := json.Marshal(gotEvs)
	y, _ := json.Marshal(wantEvs)
	if !bytes.Equal(x, y) || len(gotEvs) != 3 {
		t.Fatalf("replay\n%s\n%s", x, y)
	}
	if gotSnap, err := m2.Snapshot(b.ID); err != nil || !reflect.DeepEqual(gotSnap, wantSnap) {
		t.Fatalf("%v\n%+v\n%+v", err, gotSnap, wantSnap)
	}
	if _, err := m2.Snapshot(a.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := m2.Snapshot("nosuch"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := m2.Input(a.ID, []byte("x")); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if err := m2.Kill(a.ID, "TERM"); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if err := m2.Resize(b.ID, 5, 5); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if _, err := m2.SubscribeStream(a.ID, "stdout"); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if err := m2.Kill("nosuch", "TERM"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if lo, err := m2.SubscribeEvents(a.ID, EventFilter{}); err != nil || len(collect(t, lo)) != 0 {
		t.Fatal(err)
	}
	// ids on disk are taken
	if _, err := m2.Create(ctx5(), CreateParams{ID: a.ID, Kind: "exec", Argv: []string{"ok"}}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestCloseWithRunningSessionThenRestart(t *testing.T) {
	dir := t.TempDir()
	m1, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	h, err := m1.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	if err != nil {
		t.Fatal(err)
	}
	m1.Close()
	m2, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	in, err := m2.Get(h.ID)
	if err != nil || in.State != StateKilled || in.Ended.IsZero() {
		t.Fatalf("%+v %v", in, err)
	}
	sub, _ := m2.SubscribeEvents(h.ID, EventFilter{FromSeq: 1})
	evs := collect(t, sub)
	if len(evs) != 2 || evs[1].Type != EvSessionKilled || evs[1].Seq != 2 {
		t.Fatalf("%+v", evs)
	}
}

func TestStartupClosesOutLeftoverRunningSessions(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "sessions")
	started := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	mk := func(id string, events string) {
		d := filepath.Join(root, id)
		mkMeta(t, d, Info{ID: id, Kind: "exec", Argv: []string{"x"}, Transport: "local", State: StateRunning, Started: started})
		if err := os.WriteFile(filepath.Join(d, "events.ndjson"), []byte(events), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ev := func(seq int, typ string) string {
		return fmt.Sprintf(`{"seq":%d,"ts":"2026-01-01T00:00:00Z","session":"x","transport":"local","origin":"daemon","type":%q}`+"\n", seq, typ)
	}
	mk("left1", ev(1, "session.started")+ev(2, "t")+`{"seq":3,"ts":"2026-01-01T00:00:00Z","ses`) // partial last line
	mk("left2", "")                                                                              // no events at all
	// already finished, corrupt and meta-less dirs
	mkMeta(t, filepath.Join(root, "done1"), Info{ID: "done1", Kind: "exec", State: StateExited, Started: started})
	os.MkdirAll(filepath.Join(root, "corrupt"), 0o700)
	os.WriteFile(filepath.Join(root, "corrupt", "meta.json"), []byte("{not json"), 0o600)
	os.MkdirAll(filepath.Join(root, "nometa"), 0o700)
	os.WriteFile(filepath.Join(root, "stray-file"), []byte("x"), 0o600)

	m, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	for id, wantSeqs := range map[string]int{"left1": 3, "left2": 1} {
		in, err := m.Get(id)
		if err != nil || in.State != StateKilled || in.Ended.IsZero() || in.ExitCode != nil {
			t.Fatalf("%s: %+v %v", id, in, err)
		}
		sub, err := m.SubscribeEvents(id, EventFilter{FromSeq: 1})
		if err != nil {
			t.Fatal(err)
		}
		evs := collect(t, sub)
		if len(evs) != wantSeqs {
			t.Fatalf("%s: %+v", id, evs)
		}
		for i, e := range evs {
			if e.Seq != uint64(i+1) {
				t.Fatalf("%s gap: %+v", id, evs)
			}
		}
		last := evs[len(evs)-1]
		if last.Type != EvSessionKilled || last.Origin != OriginDaemon || killedReason(t, last) != KillDaemonRestart {
			t.Fatalf("%s: %+v", id, last)
		}
		for _, e := range evs {
			if e.Type == EvSessionExited {
				t.Fatal("session.exited must not be emitted")
			}
		}
	}
	if in, err := m.Get("done1"); err != nil || in.State != StateExited {
		t.Fatalf("%+v %v", in, err)
	}
	for _, id := range []string{"corrupt", "nometa", "stray-file"} {
		if _, err := m.Get(id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if l := m.List(ListOptions{All: true}); len(l) != 3 {
		t.Fatalf("%+v", l)
	}
	// idempotent: a second start changes nothing
	m.Close()
	m2, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	sub, _ := m2.SubscribeEvents("left1", EventFilter{FromSeq: 1})
	if evs := collect(t, sub); len(evs) != 3 {
		t.Fatalf("%+v", evs)
	}
}

func createN(t *testing.T, m *Manager, n int) []Info {
	t.Helper()
	var out []Info
	for i := 0; i < n; i++ {
		in, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ok"}})
		if err != nil {
			t.Fatal(err)
		}
		waitDone(t, m, in.ID)
		out = append(out, in)
		time.Sleep(2 * time.Millisecond)
	}
	return out
}

func memCount(m *Manager) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions)
}

func TestEvictionMaxFinished(t *testing.T) {
	m, _ := newMgrOpts(t, Options{MaxFinished: 2, FinishedTTL: -1}, okShim())
	hang, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	if err != nil {
		t.Fatal(err)
	}
	fin := createN(t, m, 4)
	if n := memCount(m); n != 3 { // running + 2 finished
		t.Fatalf("in memory: %d", n)
	}
	if i, err := m.Get(hang.ID); err != nil || i.State != StateRunning {
		t.Fatalf("running session evicted? %+v %v", i, err)
	}
	if err := m.Kill(hang.ID, "TERM"); err != nil {
		t.Fatalf("running session must stay operable: %v", err)
	}
	l := m.List(ListOptions{})
	if len(l) != 3 || l[0].ID != fin[3].ID || l[1].ID != fin[2].ID || l[2].ID != hang.ID {
		t.Fatalf("%+v", l)
	}
	// evicted ones are served from disk
	if i, err := m.Get(fin[0].ID); err != nil || i.State != StateExited {
		t.Fatalf("%+v %v", i, err)
	}
	sub, err := m.SubscribeEvents(fin[0].ID, EventFilter{FromSeq: 1})
	if err != nil || len(collect(t, sub)) != 2 {
		t.Fatal(err)
	}
	if all := m.List(ListOptions{All: true}); len(all) != 5 {
		t.Fatalf("%d", len(all))
	}
}

func TestEvictionPtyThenSnapshotFromDisk(t *testing.T) {
	scripts := map[string]childScript{"pt": func(c *fakeChild) { c.out("pty", []byte("hi")); c.finish(0, "") }}
	m, _ := newMgrOpts(t, Options{MaxFinished: 1, FinishedTTL: -1}, goodShim(scripts))
	a, _ := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"pt"}, Cols: 10, Rows: 3})
	waitDone(t, m, a.ID)
	b, _ := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"pt"}, Cols: 10, Rows: 3})
	waitDone(t, m, b.ID)
	if _, err := m.get(a.ID); err == nil {
		t.Fatal("not evicted")
	}
	sn, err := m.Snapshot(a.ID)
	if err != nil || sn.Lines[0] != "hi" || sn.Cols != 10 || sn.Rows != 3 {
		t.Fatalf("%+v %v", sn, err)
	}
}

func TestEvictionTTL(t *testing.T) {
	m, _ := newMgrOpts(t, Options{FinishedTTL: 150 * time.Millisecond}, okShim())
	fin := createN(t, m, 2)
	if n := memCount(m); n < 1 {
		t.Fatalf("%d", n)
	}
	deadline := time.Now().Add(5 * time.Second)
	for memCount(m) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("not evicted: %d", memCount(m))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if l := m.List(ListOptions{}); len(l) != 0 {
		t.Fatalf("%+v", l)
	}
	if _, err := m.Get(fin[0].ID); err != nil {
		t.Fatal(err)
	}
	if l := m.List(ListOptions{All: true}); len(l) != 2 {
		t.Fatalf("%+v", l)
	}
}

func TestMetaAtomicNoTempLeft(t *testing.T) {
	m, _ := newMgrOpts(t, Options{}, okShim())
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var bad []string
	var bmu sync.Mutex
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			ents, _ := os.ReadDir(filepath.Join(m.o.StateDir, "sessions"))
			for _, e := range ents {
				b, err := os.ReadFile(filepath.Join(m.o.StateDir, "sessions", e.Name(), MetaFile))
				if err != nil {
					continue
				}
				var in Info
				if err := json.Unmarshal(b, &in); err != nil || in.ID != e.Name() {
					bmu.Lock()
					bad = append(bad, fmt.Sprintf("%s: %q %v", e.Name(), b, err))
					bmu.Unlock()
				}
			}
		}
	}()
	createN(t, m, 25)
	close(stop)
	wg.Wait()
	if len(bad) > 0 {
		t.Fatal(bad[0])
	}
	_ = filepath.Walk(m.o.StateDir, func(p string, fi os.FileInfo, err error) error {
		if err == nil && strings.HasSuffix(p, ".tmp") {
			t.Errorf("temp file left: %s", p)
		}
		return nil
	})
	// running session has meta right after Create
	h, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	in, err := readMetaFile(sessDir(m, h.ID))
	if err != nil || in.State != StateRunning {
		t.Fatalf("%+v %v", in, err)
	}
}

func TestListOrderingDefaultAllLimit(t *testing.T) {
	dir := t.TempDir()
	m1, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	old := createN(t, m1, 3)
	m1.Close()
	m2, _ := newMgrOpts(t, Options{StateDir: dir}, okShim())
	cur := createN(t, m2, 2)
	def := m2.List(ListOptions{})
	if len(def) != 2 || def[0].ID != cur[1].ID || def[1].ID != cur[0].ID {
		t.Fatalf("default %+v", def)
	}
	all := m2.List(ListOptions{All: true})
	want := []string{cur[1].ID, cur[0].ID, old[2].ID, old[1].ID, old[0].ID}
	if len(all) != 5 {
		t.Fatalf("%+v", all)
	}
	for i := range want {
		if all[i].ID != want[i] {
			t.Fatalf("pos %d: got %s want %s", i, all[i].ID, want[i])
		}
	}
	if l := m2.List(ListOptions{All: true, Limit: 3}); len(l) != 3 || l[2].ID != old[2].ID {
		t.Fatalf("%+v", l)
	}
	if l := m2.List(ListOptions{Limit: 1}); len(l) != 1 || l[0].ID != cur[1].ID {
		t.Fatalf("%+v", l)
	}
}
