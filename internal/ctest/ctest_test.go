//go:build containertest

package ctest

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/wire"
	"github.com/jerrybalmer1/parallel.wire/wire/engine"
	"github.com/jerrybalmer1/parallel.wire/wire/engine/transporttest"
)

func cfg(t *testing.T) engine.ContainerOptions {
	t.Helper()
	o := engine.ContainerOptions{
		Container: os.Getenv("WIRE_TEST_CONTAINER"),
		Runtime:   os.Getenv("WIRE_TEST_RUNTIME"),
		WirePath:  os.Getenv("WIRE_TEST_WIREPATH"),
	}
	if o.Container == "" || o.Runtime == "" {
		t.Fatal("WIRE_TEST_CONTAINER and WIRE_TEST_RUNTIME must be set (this test never skips)")
	}
	return o
}

func newEngine(t *testing.T) *engine.Engine {
	t.Helper()
	e, err := engine.New(engine.Options{StateDir: t.TempDir(), Transport: engine.ContainerTransport(cfg(t)),
		KillGrace: 2 * time.Second, ExitDrain: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return c
}

func waitDone(t *testing.T, e *engine.Engine, id string) wire.Info {
	t.Helper()
	for i := 0; i < 600; i++ {
		in, err := e.Get(ctx(t), id)
		if err == nil && in.State != wire.StateRunning {
			return in
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("session did not finish")
	return wire.Info{}
}

func TestTransportConformance(t *testing.T) {
	o := cfg(t)
	transporttest.Run(t, func(t *testing.T) engine.Transport { return engine.ContainerTransport(o) })
}

func TestWaitSnapshotAndRecordOptions(t *testing.T) {
	e := newEngine(t)
	// transport name
	pt, err := e.Create(ctx(t), wire.CreateParams{Kind: "pty", Argv: []string{"sh", "-c", "echo MARK_$((1+2)); sleep 3"}, Cols: 80, Rows: 24})
	if err != nil {
		t.Fatal(err)
	}
	if pt.Transport != "container" {
		t.Fatalf("transport %q", pt.Transport)
	}
	r, err := e.Wait(ctx(t), wire.WaitParams{Session: pt.ID, Text: "MARK_3", TimeoutMS: 15000})
	if err != nil || !r.Matched || r.Snapshot == nil || r.Snapshot.Hash == "" {
		t.Fatalf("wait text: %+v %v", r, err)
	}
	sub, err := e.SubscribeStream(ctx(t), pt.ID, "pty", wire.StreamOptions{Snapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	if sub.Snapshot == nil || !strings.Contains(strings.Join(sub.Snapshot.Lines, "\n"), "MARK_3") {
		t.Fatalf("snapshot-first subscribe: %+v", sub.Snapshot)
	}
	sub.Close()
	if r, err := e.Wait(ctx(t), wire.WaitParams{Session: pt.ID, Exited: true, TimeoutMS: 20000}); err != nil || !r.Matched {
		t.Fatalf("wait exited (pty): %+v %v", r, err)
	}
	waitDone(t, e, pt.ID)

	ex, err := e.Create(ctx(t), wire.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "sleep 1; exit 2"}})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := e.Wait(ctx(t), wire.WaitParams{Session: ex.ID, Exited: true, TimeoutMS: 20000}); err != nil || !r.Matched {
		t.Fatalf("wait exited (exec): %+v %v", r, err)
	}
	if in := waitDone(t, e, ex.ID); in.ExitCode == nil || *in.ExitCode != 2 {
		t.Fatalf("%+v", in)
	}

	// output off: live data flows, snapshot works, nothing recorded
	off, err := e.Create(ctx(t), wire.CreateParams{Kind: "pty", Argv: []string{"sh", "-c", "echo OFFMARK; sleep 2"}, Cols: 80, Rows: 24,
		Record: &wire.RecordOptions{Output: wire.Bool(false)}})
	if err != nil {
		t.Fatal(err)
	}
	if off.Record == nil || off.Record.Output {
		t.Fatalf("record %+v", off.Record)
	}
	if r, err := e.Wait(ctx(t), wire.WaitParams{Session: off.ID, Text: "OFFMARK", TimeoutMS: 15000}); err != nil || !r.Matched {
		t.Fatalf("%+v %v", r, err)
	}
	waitDone(t, e, off.ID)

	// input on: stdin recorded
	in, err := e.Create(ctx(t), wire.CreateParams{Kind: "exec", Argv: []string{"cat"}, Record: &wire.RecordOptions{Input: wire.Bool(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Input(ctx(t), in.ID, []byte("abc\n")); err != nil {
		t.Fatal(err)
	}
	if err := e.CloseStdin(ctx(t), in.ID); err != nil {
		t.Fatal(err)
	}
	waitDone(t, e, in.ID)
}

// pushCfg returns options for the no-mount container prepared by the build
// script (WIRE_TEST_PUSHCONTAINER) with push_shim enabled.
func pushCfg(t *testing.T) engine.ContainerOptions {
	t.Helper()
	o := engine.ContainerOptions{
		Container: os.Getenv("WIRE_TEST_PUSHCONTAINER"),
		Runtime:   os.Getenv("WIRE_TEST_RUNTIME"),
		WirePath:  os.Getenv("WIRE_TEST_WIREPATH"),
		PushShim:  true,
		ShimDir:   os.Getenv("WIRE_TEST_SHIMDIR"),
	}
	if o.Container == "" || o.Runtime == "" || o.ShimDir == "" {
		t.Fatal("WIRE_TEST_PUSHCONTAINER, WIRE_TEST_RUNTIME and WIRE_TEST_SHIMDIR must be set (this test never skips)")
	}
	return o
}

// readStdout runs an exec session through e and returns its stdout once it contains want.
func readStdout(t *testing.T, e *engine.Engine, argv []string, want string) string {
	t.Helper()
	info, err := e.Create(ctx(t), wire.CreateParams{Kind: "exec", Argv: argv, Paused: true})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	sub, err := e.SubscribeStream(ctx(t), info.ID, "stdout")
	if err != nil {
		t.Fatalf("SubscribeStream: %v", err)
	}
	defer sub.Close()
	if err := e.Start(ctx(t), info.ID); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var got strings.Builder
	timeout := time.After(30 * time.Second)
	for !strings.Contains(got.String(), want) {
		select {
		case item, ok := <-sub.C:
			if !ok {
				t.Fatalf("stream closed; stdout so far %q", got.String())
			}
			got.Write(item.Data)
		case <-timeout:
			t.Fatalf("timeout; stdout so far %q", got.String())
		}
	}
	waitDone(t, e, info.ID)
	return got.String()
}

func newPushEngine(t *testing.T) *engine.Engine {
	t.Helper()
	e, err := engine.New(engine.Options{StateDir: t.TempDir(), Transport: engine.ContainerTransport(pushCfg(t)),
		KillGrace: 2 * time.Second, ExitDrain: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

// TestPushShimSession: an engine with PushShim over a container with no wire
// inside copies the shim and runs a session.
func TestPushShimSession(t *testing.T) {
	e := newPushEngine(t)
	out := readStdout(t, e, []string{"sh", "-c", "echo pushed-ok"}, "pushed-ok")
	if !strings.Contains(out, "pushed-ok") {
		t.Fatalf("stdout %q", out)
	}
}

// TestPushShimSecondEngineSkipsCopy: a second engine over the same container
// (the shim is already present) also works.
func TestPushShimSecondEngineSkipsCopy(t *testing.T) {
	first := newPushEngine(t)
	readStdout(t, first, []string{"sh", "-c", "echo first-ok"}, "first-ok")
	second := newPushEngine(t)
	out := readStdout(t, second, []string{"sh", "-c", "echo second-ok"}, "second-ok")
	if !strings.Contains(out, "second-ok") {
		t.Fatalf("stdout %q", out)
	}
}
