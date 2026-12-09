package session

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
)

func ctx5() context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	_ = cancel
	return c
}

func sessDir(m *Manager, id string) string { return filepath.Join(m.o.StateDir, "sessions", id) }

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestExecBasic(t *testing.T) {
	gate := make(chan struct{})
	scripts := map[string]childScript{
		"basic": func(c *fakeChild) {
			<-gate
			c.out("stdout", []byte("hello out"))
			c.out("stderr", []byte("hello err"))
			c.event(`{"type":"text","stream":"log","data":{"a":1},"seq":99,"ts":"x","session":"evil","origin":"daemon"}`)
			c.finish(3, "")
		},
	}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"basic"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(info.ID) != 8 || info.State != StateRunning || info.Transport != "test" {
		t.Fatalf("%+v", info)
	}
	so, _ := m.SubscribeStream(info.ID, "stdout")
	live, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	logOnly, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1, Stream: "log"})
	close(gate)
	var got []byte
	for it := range so.C {
		got = append(got, it.Data...)
	}
	if string(got) != "hello out" {
		t.Fatalf("stream got %q", got)
	}
	liveEvs := collect(t, live)
	waitDone(t, m, info.ID)
	fin, _ := m.Get(info.ID)
	if fin.State != StateExited || fin.ExitCode == nil || *fin.ExitCode != 3 || fin.Ended.IsZero() {
		t.Fatalf("%+v", fin)
	}
	d := sessDir(m, info.ID)
	if readFile(t, filepath.Join(d, "stdout.log")) != "hello out" || readFile(t, filepath.Join(d, "stderr.log")) != "hello err" {
		t.Fatal("logs wrong")
	}
	for _, n := range []string{"stdout.log.idx", "stderr.log.idx"} {
		if st, err := os.Stat(filepath.Join(d, n)); err != nil || st.Size() != 16 {
			t.Fatalf("%s: %v", n, err)
		}
	}
	if want := []string{"session.started", "text", "session.exited"}; strings.Join(types(liveEvs), ",") != strings.Join(want, ",") {
		t.Fatalf("types %v", types(liveEvs))
	}
	for i, e := range liveEvs {
		if e.Seq != uint64(i+1) || e.Session != info.ID || e.Transport != "test" || e.TS.IsZero() {
			t.Fatalf("env %d: %+v", i, e)
		}
	}
	ev := liveEvs[1]
	if ev.Origin != OriginChild || ev.Stream != "log" || string(ev.Data) != `{"a":1}` || ev.Seq == 99 {
		t.Fatalf("child event %+v", ev)
	}
	if liveEvs[2].Origin != OriginDaemon || !strings.Contains(string(liveEvs[2].Data), `"code":3`) {
		t.Fatalf("%+v", liveEvs[2])
	}
	if f := collect(t, logOnly); len(f) != 1 || f[0].Type != "text" {
		t.Fatalf("filtered %+v", f)
	}
	// events.ndjson lines equal replay.
	lines, _ := record.Replay(filepath.Join(d, "events.ndjson"), 1)
	if len(lines) != 3 {
		t.Fatalf("%d lines", len(lines))
	}
	// replay after exit equals live.
	rep, err := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	re := collect(t, rep)
	if len(re) != len(liveEvs) {
		t.Fatalf("replay %d live %d", len(re), len(liveEvs))
	}
	for i := range re {
		a, _ := json.Marshal(re[i])
		b, _ := json.Marshal(liveEvs[i])
		if !bytes.Equal(a, b) {
			t.Fatalf("replay differs at %d:\n%s\n%s", i, a, b)
		}
	}
	// from_seq=3 replays only the tail
	rep, _ = m.SubscribeEvents(info.ID, EventFilter{FromSeq: 3})
	if re := collect(t, rep); len(re) != 1 || re[0].Seq != 3 {
		t.Fatalf("%+v", re)
	}
	// live-only on a finished session closes immediately.
	lo, _ := m.SubscribeEvents(info.ID, EventFilter{})
	if re := collect(t, lo); len(re) != 0 {
		t.Fatal("live-only got events")
	}
	// double close is fine
	rep.Close()
	rep.Close()
	if _, err := m.SubscribeEvents("nope", EventFilter{}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	// replay from disk in a fresh manager (daemon restart)
	m2, err := NewManager(Options{StateDir: m.o.StateDir, Transport: &testTransport{handlers: []func(io.ReadWriteCloser){goodShim(nil)}}})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	rep2, err := m2.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if re := collect(t, rep2); len(re) != 3 {
		t.Fatalf("disk replay %d", len(re))
	}
}

func TestInvalidEventLines(t *testing.T) {
	scripts := map[string]childScript{
		"bad": func(c *fakeChild) {
			c.event(`{not json`)
			c.event(`{"type":"session.exited","data":{"code":0}}`)
			c.event(`{"type":"Protocol.violation"}`)
			c.event(`{"type":"text","stream":"BAD NAME"}`)
			c.event(`{"data":1}`)
			c.event(`[1,2]`)
			c.event(`{"type":5}`)
			// oversize, delivered in several writes, then a good line
			c.out("events", bytes.Repeat([]byte("x"), 40000))
			c.out("events", bytes.Repeat([]byte("x"), 40000))
			c.out("events", append(bytes.Repeat([]byte("x"), 40000), '\n'))
			c.event(`{"type":"ok","origin":"daemon","seq":5}`)
			c.event(``)
			c.out("events", []byte(`{"type":"unterminated"}`))
			c.finish(0, "")
		},
	}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"bad"}})
	if err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, info.ID)
	sub, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	evs := collect(t, sub)
	var invalid, ok, unterminated int
	for i, e := range evs {
		if e.Seq != uint64(i+1) {
			t.Fatalf("gap at %d: %d", i, e.Seq)
		}
		switch e.Type {
		case EvInvalidEvent:
			invalid++
			if e.Origin != OriginDaemon {
				t.Fatal("origin")
			}
		case "ok":
			ok++
			if e.Origin != OriginChild {
				t.Fatal("forged origin accepted")
			}
		case "unterminated":
			unterminated++
		}
	}
	if invalid != 8 || ok != 1 || unterminated != 1 {
		t.Fatalf("invalid=%d ok=%d unterm=%d types=%v", invalid, ok, unterminated, types(evs))
	}
	if i, _ := m.Get(info.ID); i.State != StateExited {
		t.Fatalf("%+v", i)
	}
}

func TestManyEventsReplayLiveNoGap(t *testing.T) {
	const N = 2000
	gate := make(chan struct{})
	scripts := map[string]childScript{
		"many": func(c *fakeChild) {
			<-gate
			for i := 0; i < N; i++ {
				c.event(fmt.Sprintf(`{"type":"n","data":%d}`, i))
			}
			c.finish(0, "")
		},
	}
	tt := &testTransport{handlers: []func(io.ReadWriteCloser){goodShim(scripts)}}
	m, err := NewManager(Options{StateDir: t.TempDir(), Transport: tt, SubBuffer: 100000, ExitDrain: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"many"}})
	if err != nil {
		t.Fatal(err)
	}
	close(gate)
	time.Sleep(2 * time.Millisecond) // subscribe mid-stream
	sub, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	got := collect(t, sub)
	if len(got) != N+2 {
		t.Fatalf("got %d want %d", len(got), N+2)
	}
	for i, e := range got {
		if e.Seq != uint64(i+1) {
			t.Fatalf("seq %d at %d", e.Seq, i)
		}
	}
}

func TestSlowSubscriberDoesNotBlock(t *testing.T) {
	scripts := map[string]childScript{
		"flood": func(c *fakeChild) {
			for i := 0; i < 300; i++ {
				c.event(fmt.Sprintf(`{"type":"n","data":%d}`, i))
				c.out("stdout", []byte(fmt.Sprintf("chunk%d\n", i)))
			}
			c.finish(0, "")
		},
	}
	gate := make(chan struct{})
	scripts["flood"] = func(inner childScript) childScript {
		return func(c *fakeChild) { <-gate; inner(c) }
	}(scripts["flood"])
	tt := &testTransport{handlers: []func(io.ReadWriteCloser){goodShim(scripts)}}
	m, err := NewManager(Options{StateDir: t.TempDir(), Transport: tt, SubBuffer: 4, ExitDrain: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"flood"}})
	if err != nil {
		t.Fatal(err)
	}
	slowEv, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	slowSt, _ := m.SubscribeStream(info.ID, "stdout")
	close(gate)
	start := time.Now()
	waitDone(t, m, info.ID)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("slow subscriber delayed exit: %v", d)
	}
	var dropped uint64
	for e := range slowEv.C {
		if e.Type == EvDropped && e.Origin == OriginDaemon && e.Seq == 0 {
			var d struct{ Count uint64 }
			json.Unmarshal(e.Data, &d)
			dropped += d.Count
		}
	}
	if dropped == 0 {
		t.Fatal("no wire.dropped marker for slow event subscriber")
	}
	var sdrop uint64
	for it := range slowSt.C {
		sdrop += it.Dropped
	}
	if sdrop == 0 {
		t.Fatal("no dropped marker for slow stream subscriber")
	}
	// a fresh subscriber after the fact still sees everything (from disk)
	m.o.SubBuffer = 4096
	sub, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	if got := collect(t, sub); len(got) != 302 {
		t.Fatalf("got %d", len(got))
	}
	slowEv.Close()
	slowEv.Close()
}

func TestInputAndCloseStdin(t *testing.T) {
	scripts := map[string]childScript{
		"cat": func(c *fakeChild) {
			io.Copy(&stdoutWriter{c}, c.stream("stdin"))
			select {
			case <-c.closeIn:
			case <-time.After(2 * time.Second):
				c.out("stderr", []byte("no close_stdin"))
			}
			c.finish(0, "")
		},
	}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"cat"}})
	if err != nil {
		t.Fatal(err)
	}
	so, _ := m.SubscribeStream(info.ID, "stdout")
	if err := m.Input(info.ID, []byte("hi there")); err != nil {
		t.Fatal(err)
	}
	if err := m.CloseStdin(info.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.CloseStdin(info.ID); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for it := range so.C {
		got = append(got, it.Data...)
	}
	if string(got) != "hi there" {
		t.Fatalf("%q", got)
	}
	waitDone(t, m, info.ID)
	if readFile(t, filepath.Join(sessDir(m, info.ID), "stderr.log")) != "" {
		t.Fatal("close_stdin control not delivered")
	}
	if err := m.Input(info.ID, []byte("x")); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if _, err := m.Snapshot(info.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

type stdoutWriter struct{ c *fakeChild }

func (w *stdoutWriter) Write(p []byte) (int, error) { w.c.out("stdout", p); return len(p), nil }

func TestPTY(t *testing.T) {
	release := make(chan struct{})
	scripts := map[string]childScript{
		"sh": func(c *fakeChild) {
			c.out("pty", []byte("\x1b[31mhello\x1b[0m\r\nwor"))
			c.out("pty", []byte("ld \xe2\x98")) // split multibyte
			c.out("pty", []byte("\x83!"))
			var in []byte
			buf := make([]byte, 100)
			n, _ := c.stream("pty").Read(buf)
			in = append(in, buf[:n]...)
			c.out("pty", append([]byte("\r\ngot:"), in...))
			<-release
			c.finish(0, "")
		},
	}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"sh"}, Cols: 40, Rows: 10})
	if err != nil {
		t.Fatal(err)
	}
	if info.Cols != 40 || info.Rows != 10 {
		t.Fatalf("%+v", info)
	}
	if err := m.Input(info.ID, []byte("ping")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sn, err := m.Snapshot(info.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(sn.Lines) == 10 && sn.Cols == 40 && sn.Lines[0] == "hello" && sn.Lines[1] == "world ☃!" && sn.Lines[2] == "got:ping" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("snapshot never matched: %+v", sn)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := m.Resize(info.ID, 100, 30); err != nil {
		t.Fatal(err)
	}
	if err := m.Resize(info.ID, 0, 30); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	sn, _ := m.Snapshot(info.ID)
	if sn.Cols != 100 || sn.Rows != 30 {
		t.Fatalf("%+v", sn)
	}
	close(release)
	waitDone(t, m, info.ID)
	if err := m.CloseStdin(info.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	// pty.cast
	f, _ := os.Open(filepath.Join(sessDir(m, info.ID), "pty.cast"))
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Scan()
	var hdr map[string]any
	if err := json.Unmarshal(sc.Bytes(), &hdr); err != nil || hdr["version"].(float64) != 2 || hdr["width"].(float64) != 40 {
		t.Fatalf("hdr %s %v", sc.Bytes(), err)
	}
	var out strings.Builder
	var last float64
	resize := false
	for sc.Scan() {
		var ev []any
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil || len(ev) != 3 {
			t.Fatalf("bad line %q", sc.Bytes())
		}
		if ts := ev[0].(float64); ts < last {
			t.Fatal("time not monotonic")
		} else {
			last = ts
		}
		switch ev[1] {
		case "o":
			out.WriteString(ev[2].(string))
		case "r":
			resize = ev[2] == "100x30"
		}
	}
	if !resize || !strings.Contains(out.String(), "world ☃!") {
		t.Fatalf("resize=%v out=%q", resize, out.String())
	}
}

func killedReason(t *testing.T, e Envelope) string {
	t.Helper()
	var d struct{ Reason string }
	if err := json.Unmarshal(e.Data, &d); err != nil {
		t.Fatal(err)
	}
	return d.Reason
}

func TestKillPath(t *testing.T) {
	scripts := map[string]childScript{
		// trap "exit 0" TERM; sleep 30
		"trapper": func(c *fakeChild) {
			if <-c.sigs == "TERM" {
				c.finish(0, "")
			}
		},
		// ignores everything but KILL
		"ignorer": func(c *fakeChild) {
			for sig := range c.sigs {
				if sig == "KILL" {
					c.finish(-1, "KILL")
					return
				}
			}
		},
		"silent": func(c *fakeChild) { select {} },
	}
	m, _ := newTestMgr(t, goodShim(scripts))

	// TERM delivered, child exits 0: exited (not killed), signaled before exited.
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"trapper"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Kill(info.ID, "BOGUS"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if err := m.Kill(info.ID, "TERM"); err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, info.ID)
	fin, _ := m.Get(info.ID)
	if fin.State != StateExited || fin.ExitCode == nil || *fin.ExitCode != 0 {
		t.Fatalf("%+v", fin)
	}
	sub, _ := m.SubscribeEvents(info.ID, EventFilter{FromSeq: 1})
	evs := collect(t, sub)
	if strings.Join(types(evs), ",") != "session.started,session.signaled,session.exited" {
		t.Fatalf("%v", types(evs))
	}
	if !strings.Contains(string(evs[1].Data), `"sig":"TERM"`) || evs[1].Origin != OriginDaemon {
		t.Fatalf("%+v", evs[1])
	}
	if err := m.Kill(info.ID, ""); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}

	// A child that ignores INT keeps running: only session.signaled, no timer.
	ig, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ignorer"}})
	if err != nil {
		t.Fatal(err)
	}
	live, _ := m.SubscribeEvents(ig.ID, EventFilter{FromSeq: 1})
	if err := m.Kill(ig.ID, "INT"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * m.o.KillGrace) // well past KillGrace: no timer may fire
	if i, _ := m.Get(ig.ID); i.State != StateRunning {
		t.Fatalf("after INT: %+v", i)
	}
	// KILL: signaled{KILL}; the shim reports exited -> exited, never killed.
	if err := m.Kill(ig.ID, ""); err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, ig.ID)
	fin, _ = m.Get(ig.ID)
	if fin.State != StateExited || fin.ExitCode == nil || *fin.ExitCode != -1 || fin.Signal != "KILL" {
		t.Fatalf("%+v", fin)
	}
	evs = collect(t, live)
	if got := strings.Join(types(evs), ","); got != "session.started,session.signaled,session.signaled,session.exited" {
		t.Fatalf("%s", got)
	}
	if !strings.Contains(string(evs[1].Data), `"INT"`) || !strings.Contains(string(evs[2].Data), `"KILL"`) {
		t.Fatalf("%s %s", evs[1].Data, evs[2].Data)
	}

	// KILL with a silent shim: the daemon ends it itself after KillGrace.
	si, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"silent"}})
	if err != nil {
		t.Fatal(err)
	}
	live, _ = m.SubscribeEvents(si.ID, EventFilter{FromSeq: 1})
	st := time.Now()
	if err := m.Kill(si.ID, "KILL"); err != nil {
		t.Fatal(err)
	}
	waitDone(t, m, si.ID)
	if d := time.Since(st); d < 250*time.Millisecond || d > 5*time.Second {
		t.Fatalf("grace %v", d)
	}
	fin, _ = m.Get(si.ID)
	if fin.State != StateKilled || fin.ExitCode != nil {
		t.Fatalf("%+v", fin)
	}
	evs = collect(t, live)
	if got := strings.Join(types(evs), ","); got != "session.started,session.signaled,session.killed" {
		t.Fatalf("%s", got)
	}
	if r := killedReason(t, evs[2]); r != KillTimeout {
		t.Fatalf("reason %q", r)
	}
	for i, e := range evs {
		if e.Seq != uint64(i+1) {
			t.Fatalf("seq gap: %+v", e)
		}
	}
	// the connection survived: another session works
	if _, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"nothing"}}); err != nil {
		t.Fatal(err)
	}
}

// A non-KILL signal never starts the kill-grace timer.
func TestSignalThenSilentTERMDoesNotStartTimer(t *testing.T) {
	scripts := map[string]childScript{"silent": func(c *fakeChild) { select {} }}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"silent"}})
	if err := m.Kill(info.ID, "TERM"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * m.o.KillGrace)
	if i, _ := m.Get(info.ID); i.State != StateRunning {
		t.Fatalf("%+v", i)
	}
}

func TestConnectionDeathKillsSessionsAndRestarts(t *testing.T) {
	scripts := map[string]childScript{"hang": func(c *fakeChild) { <-c.sigs }}
	m, tt := newTestMgr(t, goodShim(scripts))
	a, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	if tt.startCount() != 1 {
		t.Fatalf("one shim connection for many sessions, got %d", tt.startCount())
	}
	tt.mu.Lock()
	tt.conns[0].Close() // shim dies
	tt.mu.Unlock()
	for _, id := range []string{a.ID, b.ID} {
		waitDone(t, m, id)
		i, _ := m.Get(id)
		sub, _ := m.SubscribeEvents(id, EventFilter{FromSeq: 1})
		evs := collect(t, sub)
		if i.State != StateKilled || types(evs)[len(evs)-1] != EvSessionKilled {
			t.Fatalf("%+v %v", i, types(evs))
		}
	}
	if _, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}}); err != nil {
		t.Fatal(err)
	}
	if tt.startCount() != 2 {
		t.Fatalf("starts %d", tt.startCount())
	}
}

func TestSpawnErrorKeepsRecording(t *testing.T) {
	h := func(rwc io.ReadWriteCloser) {
		sh := &fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
			sh.send(&proto.Error{ID: m.ID, Message: "exec failed"})
			return true
		}}
		sh.serve(rwc)
	}
	m, _ := newTestMgr(t, h)
	_, err := m.Create(ctx5(), CreateParams{ID: "bad1", Kind: "exec", Argv: []string{"x"}})
	if err == nil || !strings.Contains(err.Error(), "exec failed") {
		t.Fatal(err)
	}
	i, err := m.Get("bad1")
	if err != nil || i.State != StateKilled {
		t.Fatalf("%+v %v", i, err)
	}
	if !strings.Contains(readFile(t, filepath.Join(sessDir(m, "bad1"), "events.ndjson")), "session.killed") {
		t.Fatal("no killed event recorded")
	}
	// duplicate id refused
	if _, err := m.Create(ctx5(), CreateParams{ID: "bad1", Kind: "exec", Argv: []string{"x"}}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestCreateValidation(t *testing.T) {
	m, tt := newTestMgr(t, goodShim(nil))
	for _, p := range []CreateParams{
		{Kind: "", Argv: []string{"x"}},
		{Kind: "exec"},
		{Kind: "exec", Argv: []string{"x"}, Cols: 5},
		{Kind: "pty", Argv: []string{"x"}},
		{Kind: "exec", Argv: []string{"x"}, ID: "../etc"},
		{Kind: "pty", Argv: []string{"x"}, Cols: 20000, Rows: 1},
	} {
		if _, err := m.Create(ctx5(), p); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%+v: %v", p, err)
		}
	}
	if tt.startCount() != 0 {
		t.Fatal("shim started for invalid params")
	}
}

// ---- hostile shims -------------------------------------------------------------------

func daemonLog(t *testing.T, m *Manager) []Envelope {
	t.Helper()
	b := readFile(t, filepath.Join(m.o.StateDir, "daemon.ndjson"))
	var out []Envelope
	for _, l := range strings.Split(strings.TrimSpace(b), "\n") {
		if l == "" {
			continue
		}
		var e Envelope
		if err := json.Unmarshal([]byte(l), &e); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

func TestHostileShims(t *testing.T) {
	goodScripts := map[string]childScript{"ok": func(c *fakeChild) { c.out("stdout", []byte("fine")); c.finish(0, "") }}
	cases := map[string]func(io.ReadWriteCloser){
		"opens-stream": func(rwc io.ReadWriteCloser) {
			(&fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
				sh.ys.OpenStream()
				time.Sleep(time.Second)
				return true
			}}).serve(rwc)
		},
		"huge-frame": func(rwc io.ReadWriteCloser) {
			(&fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
				rawBigFrame(sh)
				time.Sleep(time.Second) // stays silent: reading the body would hang
				return true
			}}).serve(rwc)
		},
		"unknown-spawned": func(rwc io.ReadWriteCloser) {
			(&fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
				sh.send(&proto.Spawned{ID: "someone-else"})
				time.Sleep(time.Second)
				return true
			}}).serve(rwc)
		},
		"garbage-message": func(rwc io.ReadWriteCloser) {
			(&fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
				proto.WriteFrame(sh.ctl, []byte(`{"type":"spawned","id":"x","extra":1}`))
				time.Sleep(time.Second)
				return true
			}}).serve(rwc)
		},
		"wrong-direction": func(rwc io.ReadWriteCloser) {
			(&fakeShim{onSpawn: func(sh *fakeShim, m *proto.Spawn) bool {
				sh.send(&proto.Resize{ID: m.ID, Cols: 1, Rows: 1})
				time.Sleep(time.Second)
				return true
			}}).serve(rwc)
		},
		"version-mismatch": func(rwc io.ReadWriteCloser) { (&fakeShim{helloVersion: 99}).serve(rwc) },
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			m, tt := newTestMgr(t, bad, goodShim(goodScripts))
			st := time.Now()
			_, err := m.Create(ctx5(), CreateParams{ID: "victim", Kind: "exec", Argv: []string{"ok"}})
			if err == nil {
				t.Fatal("create succeeded against hostile shim")
			}
			if d := time.Since(st); d > 2500*time.Millisecond {
				t.Fatalf("took %v (frame buffered / waited for timeout?)", d)
			}
			var viol int
			for _, e := range daemonLog(t, m) {
				if e.Type == EvProtocolViolation && e.Origin == OriginDaemon {
					viol++
				}
			}
			if viol != 1 {
				t.Fatalf("daemon.ndjson violations: %d", viol)
			}
			if name != "version-mismatch" {
				waitDone(t, m, "victim")
				i, _ := m.Get("victim")
				sub, _ := m.SubscribeEvents("victim", EventFilter{FromSeq: 1})
				ts := strings.Join(types(collect(t, sub)), ",")
				if i.State != StateKilled || !strings.Contains(ts, EvProtocolViolation) || !strings.Contains(ts, EvSessionKilled) || !strings.Contains(ts, EvProtocolViolation+","+EvSessionKilled) {
					t.Fatalf("%+v %s", i, ts)
				}
			}
			// the daemon keeps serving: a good shim takes the next Create.
			info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ok"}})
			if err != nil {
				t.Fatalf("second create: %v", err)
			}
			waitDone(t, m, info.ID)
			if i, _ := m.Get(info.ID); i.State != StateExited {
				t.Fatalf("%+v", i)
			}
			if tt.startCount() != 2 {
				t.Fatalf("starts %d", tt.startCount())
			}
		})
	}
}

func TestViolationDuringRunningSessionAffectsAllSessions(t *testing.T) {
	var shRef *fakeShim
	scripts := map[string]childScript{
		"hang": func(c *fakeChild) { <-c.sigs },
		"evil": func(c *fakeChild) { c.sh.ys.OpenStream() },
	}
	h := func(rwc io.ReadWriteCloser) { shRef = &fakeShim{scripts: scripts}; shRef.serve(rwc) }
	m, _ := newTestMgr(t, h, goodShim(nil))
	a, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"evil"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{a.ID, b.ID} {
		waitDone(t, m, id)
		sub, _ := m.SubscribeEvents(id, EventFilter{FromSeq: 1})
		ts := strings.Join(types(collect(t, sub)), ",")
		if !strings.Contains(ts, EvProtocolViolation) {
			t.Fatalf("%s: %s", id, ts)
		}
	}
	if v := daemonLog(t, m); len(v) != 1 || v[0].Type != EvProtocolViolation {
		t.Fatalf("%+v", v)
	}
}

func TestMaxSessionsAndClose(t *testing.T) {
	scripts := map[string]childScript{"hang": func(c *fakeChild) { <-c.sigs }}
	tt := &testTransport{handlers: []func(io.ReadWriteCloser){goodShim(scripts)}}
	m, err := NewManager(Options{StateDir: t.TempDir(), Transport: tt, MaxSessions: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}}); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	for _, i := range m.List(ListOptions{}) {
		if i.State != StateKilled {
			t.Fatalf("%+v", i)
		}
	}
	if _, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"hang"}}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	m.Close()
}

func TestNoGoroutineLeak(t *testing.T) {
	time.Sleep(100 * time.Millisecond)
	before := runtime.NumGoroutine()
	scripts := map[string]childScript{
		"ok":   func(c *fakeChild) { c.out("stdout", []byte("x")); c.finish(0, "") },
		"hang": func(c *fakeChild) { <-c.sigs },
	}
	tt := &testTransport{handlers: []func(io.ReadWriteCloser){goodShim(scripts)}}
	m, _ := NewManager(Options{StateDir: t.TempDir(), Transport: tt, SubBuffer: 2, KillGrace: 100 * time.Millisecond})
	a, _ := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"ok"}})
	h, _ := m.Create(ctx5(), CreateParams{Kind: "pty", Argv: []string{"hang"}, Cols: 10, Rows: 5})
	m.SubscribeEvents(h.ID, EventFilter{FromSeq: 1})
	m.SubscribeStream(h.ID, "pty")
	s1, _ := m.SubscribeEvents(a.ID, EventFilter{FromSeq: 1})
	waitDone(t, m, a.ID)
	s1.Close()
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

func TestExitDrainWhenStreamsNeverClose(t *testing.T) {
	scripts := map[string]childScript{
		"leaky": func(c *fakeChild) {
			c.out("stdout", []byte("bye"))
			c.sh.send(&proto.Exited{ID: c.id, Code: 7}) // streams left open
		},
	}
	m, _ := newTestMgr(t, goodShim(scripts))
	info, err := m.Create(ctx5(), CreateParams{Kind: "exec", Argv: []string{"leaky"}})
	if err != nil {
		t.Fatal(err)
	}
	st := time.Now()
	waitDone(t, m, info.ID)
	if d := time.Since(st); d < 400*time.Millisecond || d > 4*time.Second {
		t.Fatalf("drain took %v", d)
	}
	i, _ := m.Get(info.ID)
	if i.State != StateExited || i.ExitCode == nil || *i.ExitCode != 7 {
		t.Fatalf("%+v", i)
	}
}
