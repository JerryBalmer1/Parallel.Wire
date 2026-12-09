//go:build linux

package e2e

import (
	"context"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/internal/transport"
)

// slowConn throttles reads from the shim to roughly bytesPerSec.
type slowConn struct {
	io.ReadWriteCloser
}

func (s slowConn) Read(p []byte) (int, error) {
	if len(p) > 32*1024 {
		p = p[:32*1024]
	}
	n, err := s.ReadWriteCloser.Read(p)
	time.Sleep(31 * time.Millisecond) // 32 KiB / 31 ms ~ 1 MiB/s
	return n, err
}

func slowLocal() transport.Transport {
	return transportFunc(func(c context.Context) (io.ReadWriteCloser, error) {
		rwc, err := local().Start(c)
		if err != nil {
			return nil, err
		}
		return slowConn{rwc}, nil
	})
}

func (e *env) waitDoneFor(id string, d time.Duration) session.Info {
	e.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if info, err := e.mgr.Get(id); err == nil && info.State != session.StateRunning {
			return info
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.t.Fatal("session did not finish")
	return session.Info{}
}

// Output must never be cut: 20 MiB, daemon reads ~1 MiB/s, child exits at once.
func TestNoOutputCutSlowDaemon(t *testing.T) {
	const size = 20 << 20
	e := newEnv(t, slowLocal())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c",
		"head -c 20971520 /dev/zero | tr '\\000' x"}})
	done := e.waitDoneFor(info.ID, 120*time.Second)
	if done.State != session.StateExited || done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("%+v", done)
	}
	f, err := os.Open(filepath.Join(e.state, "sessions", info.ID, "stdout.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	n, _ := io.Copy(h, f)
	if n != size {
		t.Fatalf("stdout.log is %d bytes, want %d", n, size)
	}
	want := sha256.New()
	chunk := []byte(strings.Repeat("x", 1<<20))
	for i := 0; i < 20; i++ {
		want.Write(chunk)
	}
	if string(h.Sum(nil)) != string(want.Sum(nil)) {
		t.Fatal("checksum mismatch")
	}
}

// A silent descendant holding the pipes open must not keep the session alive
// beyond the idle bound.
func TestSilentDescendantEndsWithinIdleBound(t *testing.T) {
	e := newEnv(t, local())
	start := time.Now()
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "sleep 30 & echo hi"}})
	done := e.waitDoneFor(info.ID, 15*time.Second)
	if d := time.Since(start); d > 8*time.Second {
		t.Fatalf("took %v", d)
	}
	if done.State != session.StateExited {
		t.Fatalf("%+v", done)
	}
	if !strings.Contains(string(e.file(info.ID, "stdout.log")), "hi") {
		t.Fatal("lost output")
	}
}

func evTypes(t *testing.T, e *env, id string) []string {
	sub, err := e.cl.SubscribeEvents(ctx(t), id, session.EventFilter{FromSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, ev := range collectEvents(t, sub) {
		out = append(out, ev.Type)
	}
	return out
}

func TestKillSemantics(t *testing.T) {
	e := newEnv(t, local())
	// TERM handled by the child: ends as exited code 0, with session.exited.
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", `trap "exit 0" TERM; sleep 30 & wait`}})
	time.Sleep(300 * time.Millisecond)
	if err := e.cl.Kill(ctx(t), info.ID, "TERM"); err != nil {
		t.Fatal(err)
	}
	done := e.waitDone(info.ID)
	if done.State != session.StateExited || done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("%+v", done)
	}
	types := strings.Join(evTypes(t, e, info.ID), ",")
	if !strings.Contains(types, "session.signaled") || !strings.HasSuffix(types, "session.exited") || strings.Contains(types, "session.killed") {
		t.Fatalf("events: %s", types)
	}

	// A child ignoring INT keeps running after INT.
	info = e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", `trap "" INT; sleep 2; echo done`}})
	time.Sleep(300 * time.Millisecond)
	if err := e.cl.Kill(ctx(t), info.ID, "INT"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if cur, _ := e.mgr.Get(info.ID); cur.State != session.StateRunning {
		t.Fatalf("not running after INT: %+v", cur)
	}
	done = e.waitDone(info.ID)
	if done.State != session.StateExited || *done.ExitCode != 0 || !strings.Contains(string(e.file(info.ID, "stdout.log")), "done") {
		t.Fatalf("%+v", done)
	}

	// KILL: shim reports exited (signal KILL) -> exited, not killed.
	info = e.create(session.CreateParams{Kind: "exec", Argv: []string{"sleep", "30"}})
	time.Sleep(200 * time.Millisecond)
	if err := e.cl.Kill(ctx(t), info.ID, ""); err != nil {
		t.Fatal(err)
	}
	done = e.waitDone(info.ID)
	if done.State != session.StateExited || done.Signal != "KILL" {
		t.Fatalf("%+v", done)
	}
}

// Restart: sessions survive on disk, a running leftover is closed out.
func TestRestartRecovery(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh", "-c", "echo persisted; exit 0"}, Cols: 80, Rows: 24})
	e.waitDone(info.ID)
	run := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sleep", "30"}})
	e.mgr.Close()

	m2, err := session.NewManager(session.Options{StateDir: e.state, Transport: local(), TransportName: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if got := len(m2.List(session.ListOptions{})); got != 0 {
		t.Fatalf("default list should be memory only, got %d", got)
	}
	if got := len(m2.List(session.ListOptions{All: true})); got != 2 {
		t.Fatalf("all: %d", got)
	}
	snap, err := m2.Snapshot(info.ID)
	if err != nil || !strings.Contains(strings.Join(snap.Lines, "\n"), "persisted") {
		t.Fatalf("snapshot %+v %v", snap, err)
	}
	g, err := m2.Get(run.ID)
	if err != nil || g.State != session.StateKilled {
		t.Fatalf("%+v %v", g, err)
	}
	sub, _ := m2.SubscribeEvents(run.ID, session.EventFilter{FromSeq: 1})
	var last session.Envelope
	var prev uint64
	for ev := range sub.C {
		if ev.Seq != prev+1 {
			t.Fatalf("gap %d -> %d", prev, ev.Seq)
		}
		prev, last = ev.Seq, ev
	}
	if last.Type != "session.killed" || !strings.Contains(string(last.Data), "daemon_restart") {
		t.Fatalf("%+v", last)
	}
}

// A Paused session lets the client subscribe before any output flows, so even
// instantly-exiting children never lose output.
func TestPausedStartLosesNothing(t *testing.T) {
	e := newEnv(t, local())
	for i := 0; i < 20; i++ {
		info, err := e.cl.Create(ctx(t), session.CreateParams{Kind: "exec", Argv: []string{"echo", "hi"}, Paused: true})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := e.cl.SubscribeStream(ctx(t), info.ID, "stdout")
		if err != nil {
			t.Fatal(err)
		}
		if err := e.cl.Start(ctx(t), info.ID); err != nil {
			t.Fatal(err)
		}
		var got strings.Builder
		for it := range sub.C {
			got.Write(it.Data)
		}
		if got.String() != "hi\n" {
			t.Fatalf("iteration %d: got %q", i, got.String())
		}
		if err := e.cl.Start(ctx(t), info.ID); err == nil {
			t.Fatal("second Start should fail")
		}
	}
}
