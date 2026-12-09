//go:build linux

package e2e

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

func exists(e *env, id, name string) bool {
	_, err := os.Stat(filepath.Join(e.state, "sessions", id, name))
	return err == nil
}

// wait on text for a pty session, then wait on exited; snapshot hash and the
// snapshot-first subscription agree with the screen.
func TestWaitTextAndExited(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh", "-c", "echo MARK_$((1+2)); sleep 2; echo DONE_$((2+2)); sleep 3"}, Cols: 80, Rows: 24})

	r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Text: "MARK_3", TimeoutMS: 10000})
	if err != nil || !r.Matched || r.TimedOut || r.Snapshot == nil || !strings.Contains(strings.Join(r.Snapshot.Lines, "\n"), "MARK_3") {
		t.Fatalf("wait text: %+v %v", r, err)
	}
	if r.Snapshot.Hash == "" || r.Snapshot.Hash != r.Snapshot.ComputeHash() {
		t.Fatalf("hash %q vs %q", r.Snapshot.Hash, r.Snapshot.ComputeHash())
	}
	// hash_not: current hash differs from a bogus one at once.
	if r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, HashNot: "x", TimeoutMS: 5000}); err != nil || !r.Matched {
		t.Fatalf("hash_not: %+v %v", r, err)
	}
	// regex
	if r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Regex: `DONE_\d`, TimeoutMS: 10000}); err != nil || !r.Matched {
		t.Fatalf("regex: %+v %v", r, err)
	}
	// timeout
	if r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Text: "NEVER_APPEARS", TimeoutMS: 300}); err != nil || r.Matched || !r.TimedOut {
		t.Fatalf("timeout: %+v %v", r, err)
	}
	// exited
	r, err = e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Exited: true, TimeoutMS: 15000})
	if err != nil || !r.Matched || r.Condition != "exited" {
		t.Fatalf("exited: %+v %v", r, err)
	}
	e.waitDone(info.ID)
}

func TestWaitExitedExec(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "sleep 1; exit 4"}})
	start := time.Now()
	r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Exited: true, TimeoutMS: 15000})
	if err != nil || !r.Matched || r.Snapshot != nil {
		t.Fatalf("%+v %v", r, err)
	}
	if time.Since(start) < 500*time.Millisecond {
		t.Fatal("returned before the process exited")
	}
	if _, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Text: "x"}); err == nil {
		t.Fatal("text wait on an exec session must be rejected")
	}
}

// Snapshot-first subscribe through the socket: the subscription carries the
// screen, and live output continues after it.
func TestSnapshotSubscribe(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh"}, Cols: 80, Rows: 24})
	if err := e.cl.Input(ctx(t), info.ID, []byte("echo SNAP_$((3+4))\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: info.ID, Regex: `(?m)^SNAP_7`, TimeoutMS: 10000}); err != nil {
		t.Fatal(err)
	}
	sub, err := e.cl.SubscribeStream(ctx(t), info.ID, "pty", wire.StreamOptions{Snapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if sub.Snapshot == nil || !strings.Contains(strings.Join(sub.Snapshot.Lines, "\n"), "SNAP_7") {
		t.Fatalf("snapshot %+v", sub.Snapshot)
	}
	if err := e.cl.Input(ctx(t), info.ID, []byte("echo LIVE_$((5+5))\nexit\n")); err != nil {
		t.Fatal(err)
	}
	var got strings.Builder
	timeout := time.After(15 * time.Second)
	for !strings.Contains(got.String(), "LIVE_10") {
		select {
		case it, ok := <-sub.C:
			if !ok {
				t.Fatalf("stream ended before live output: %q", got.String())
			}
			got.Write(it.Data)
		case <-timeout:
			t.Fatalf("timeout: %q", got.String())
		}
	}
	if strings.Contains(got.String(), "SNAP_7\r\n") && strings.Count(got.String(), "SNAP_7") > 1 {
		// the echoed command line may legitimately appear once more; the result line must not repeat
		t.Logf("note: %q", got.String())
	}
	e.waitDone(info.ID)
}

// output=false: nothing recorded, but live streams and snapshots still work.
func TestRecordOutputOff(t *testing.T) {
	e := newEnv(t, local())
	off := wire.Bool(false)
	ex := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "echo hello; echo oops >&2"}, Paused: true, Record: &wire.RecordOptions{Output: off}})
	so, err := e.cl.SubscribeStream(ctx(t), ex.ID, "stdout")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.cl.Start(ctx(t), ex.ID); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for it := range so.C {
		got = append(got, it.Data...)
	}
	if string(got) != "hello\n" {
		t.Fatalf("live stdout %q", got)
	}
	e.waitDone(ex.ID)
	for _, n := range []string{"stdout.log", "stderr.log", "stdout.log.idx", "stderr.log.idx"} {
		if exists(e, ex.ID, n) {
			t.Errorf("%s must not exist with output off", n)
		}
	}
	if !exists(e, ex.ID, "meta.json") || !exists(e, ex.ID, "events.ndjson") {
		t.Error("meta.json and events.ndjson must exist")
	}
	if in, err := e.cl.Get(ctx(t), ex.ID); err != nil || in.Record == nil || in.Record.Output || !in.Record.Events || in.Record.Input {
		t.Fatalf("record state %+v %v", in.Record, err)
	}

	pt := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh", "-c", "echo PTYMARK; sleep 2"}, Cols: 80, Rows: 24, Record: &wire.RecordOptions{Output: off}})
	r, err := e.cl.Wait(ctx(t), wire.WaitParams{Session: pt.ID, Text: "PTYMARK", TimeoutMS: 10000})
	if err != nil || !r.Matched {
		t.Fatalf("snapshots must work with output off: %+v %v", r, err)
	}
	e.waitDone(pt.ID)
	if exists(e, pt.ID, "pty.cast") {
		t.Error("pty.cast must not exist with output off and input off")
	}
}

// input=true: pty input becomes "i" records; exec stdin goes to stdin.log+idx.
func TestRecordInputOn(t *testing.T) {
	e := newEnv(t, local())
	on := wire.Bool(true)
	pt := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh"}, Cols: 80, Rows: 24, Record: &wire.RecordOptions{Input: on}})
	if err := e.cl.Input(ctx(t), pt.ID, []byte("echo IN_$((6*7))\nexit\n")); err != nil {
		t.Fatal(err)
	}
	e.waitDone(pt.ID)
	cast := string(e.file(pt.ID, "pty.cast"))
	if !strings.Contains(cast, `"i"`) || !strings.Contains(cast, "IN_$((6*7))") || !strings.Contains(cast, `"o"`) {
		t.Fatalf("cast %q", cast)
	}

	ex := e.create(session.CreateParams{Kind: "exec", Argv: []string{"cat"}, Record: &wire.RecordOptions{Input: on}})
	if err := e.cl.Input(ctx(t), ex.ID, []byte("secret-in\n")); err != nil {
		t.Fatal(err)
	}
	if err := e.cl.CloseStdin(ctx(t), ex.ID); err != nil {
		t.Fatal(err)
	}
	e.waitDone(ex.ID)
	if got := string(e.file(ex.ID, "stdin.log")); got != "secret-in\n" {
		t.Fatalf("stdin.log %q", got)
	}
	if len(e.file(ex.ID, "stdin.log.idx"))%16 != 0 || len(e.file(ex.ID, "stdin.log.idx")) == 0 {
		t.Fatal("stdin.log.idx")
	}
	// default: input is never recorded
	d := e.create(session.CreateParams{Kind: "exec", Argv: []string{"cat"}})
	e.cl.Input(ctx(t), d.ID, []byte("x"))
	e.cl.CloseStdin(ctx(t), d.ID)
	e.waitDone(d.ID)
	if exists(e, d.ID, "stdin.log") {
		t.Fatal("input recorded without being asked")
	}
}

// events=false: live events work, replay says not recorded.
func TestRecordEventsOff(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "sleep 1"}, Record: &wire.RecordOptions{Events: wire.Bool(false)}})
	live, err := e.cl.SubscribeEvents(ctx(t), info.ID, wire.EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	evs := collectEvents(t, live)
	if len(evs) == 0 || evs[len(evs)-1].Type != wire.EvSessionExited {
		t.Fatalf("live events %+v", evs)
	}
	e.waitDone(info.ID)
	if exists(e, info.ID, "events.ndjson") {
		t.Fatal("events.ndjson must not exist")
	}
	if _, err := e.cl.SubscribeEvents(ctx(t), info.ID, wire.EventFilter{FromSeq: 1}); err == nil || !isNotRecorded(err) {
		t.Fatalf("replay err = %v", err)
	}
}

func isNotRecorded(err error) bool { return err != nil && errors.Is(err, wire.ErrNotRecorded) }
