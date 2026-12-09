//go:build linux

package shim

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

type pipeConn struct {
	io.Reader
	io.Writer
	cl []io.Closer
}

func (p pipeConn) Close() error {
	for _, c := range p.cl {
		c.Close()
	}
	return nil
}

type harness struct {
	t      *testing.T
	sess   *yamux.Session
	ctl    *yamux.Stream
	runErr chan error
}

func newPipes() (shimIn *io.PipeReader, shimOut *io.PipeWriter, cli pipeConn) {
	cr, cw := io.Pipe() // client -> shim
	sr, sw := io.Pipe() // shim -> client
	return cr, sw, pipeConn{Reader: sr, Writer: cw, cl: []io.Closer{cw, sr}}
}

func start(t *testing.T) *harness {
	t.Helper()
	in, out, cli := newPipes()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &harness{t: t, runErr: make(chan error, 1)}
	go func() { h.runErr <- Run(ctx, in, out) }()
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	cfg.EnableKeepAlive = false
	sess, err := yamux.Client(cli, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Close() })
	h.sess = sess
	ctl, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	h.ctl = ctl
	return h
}

func (h *harness) hello(version int) {
	h.t.Helper()
	b, _ := proto.Marshal(&proto.Hello{ProtoVersion: proto.Version})
	if version != proto.Version {
		b = []byte(`{"type":"hello","proto_version":` + strconv.Itoa(version) + `}`)
	}
	if err := proto.WriteFrame(h.ctl, b); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) read() any {
	h.t.Helper()
	h.ctl.SetReadDeadline(time.Now().Add(10 * time.Second))
	m, err := proto.ReadMsg(h.ctl)
	if err != nil {
		h.t.Fatalf("read control: %v", err)
	}
	return m
}

func (h *harness) ready() {
	h.t.Helper()
	h.hello(proto.Version)
	if _, ok := h.read().(*proto.Hello); !ok {
		h.t.Fatal("want hello")
	}
}

func (h *harness) spawn(sp *proto.Spawn) map[string]*yamux.Stream {
	h.t.Helper()
	if err := proto.WriteMsg(h.ctl, sp); err != nil {
		h.t.Fatal(err)
	}
	switch m := h.read().(type) {
	case *proto.Spawned:
	case *proto.Error:
		h.t.Fatalf("spawn error: %s", m.Message)
	default:
		h.t.Fatalf("unexpected %T", m)
	}
	st := map[string]*yamux.Stream{}
	for _, name := range proto.StreamsFor(sp.Kind) {
		if err := proto.WriteMsg(h.ctl, &proto.Open{ID: sp.ID, Stream: name}); err != nil {
			h.t.Fatal(err)
		}
		s, err := h.sess.OpenStream()
		if err != nil {
			h.t.Fatal(err)
		}
		if err := proto.WriteHeader(s, proto.StreamHeader{ID: sp.ID, Stream: name}); err != nil {
			h.t.Fatal(err)
		}
		st[name] = s
	}
	return st
}

func readAll(t *testing.T, r io.Reader) string {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	return string(b)
}

func (h *harness) exited() *proto.Exited {
	h.t.Helper()
	e, ok := h.read().(*proto.Exited)
	if !ok {
		h.t.Fatal("want exited")
	}
	return e
}

func TestHelloMismatch(t *testing.T) {
	h := start(t)
	h.hello(99)
	select {
	case err := <-h.runErr:
		if err == nil {
			t.Fatal("want error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestExecStdoutStderrExit(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "a", Kind: proto.KindExec, Argv: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}})
	st["stdin"].Close()
	if got := readAll(t, st["stdout"]); got != "out\n" {
		t.Fatalf("stdout %q", got)
	}
	if got := readAll(t, st["stderr"]); got != "err\n" {
		t.Fatalf("stderr %q", got)
	}
	if got := readAll(t, st["events"]); got != "" {
		t.Fatalf("events %q", got)
	}
	if e := h.exited(); e.ID != "a" || e.Code != 3 || e.Signal != "" {
		t.Fatalf("%+v", e)
	}
}

func TestEventsVerbatim(t *testing.T) {
	h := start(t)
	h.ready()
	line := `{"type":"text","stream":"build","data":"hi"}`
	st := h.spawn(&proto.Spawn{ID: "e", Kind: proto.KindExec, Argv: []string{"sh", "-c", `echo '` + line + `' >&3; echo "$WIRE_EVENT_FD"`}})
	st["stdin"].Close()
	if got := readAll(t, st["events"]); got != line+"\n" {
		t.Fatalf("events %q", got)
	}
	if got := readAll(t, st["stdout"]); got != "3\n" {
		t.Fatalf("stdout %q", got)
	}
	readAll(t, st["stderr"])
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

func TestPTYResize(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "p", Kind: proto.KindPTY, Argv: []string{"sh", "-c", "read x; stty size"}, Cols: 80, Rows: 24})
	if err := proto.WriteMsg(h.ctl, &proto.Resize{ID: "p", Cols: 100, Rows: 30}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	st["pty"].Write([]byte("\n"))
	got := readAll(t, st["pty"])
	if !strings.Contains(got, "30 100") {
		t.Fatalf("pty output %q", got)
	}
	readAll(t, st["events"])
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

func TestSignalKill(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "k", Kind: proto.KindExec, Argv: []string{"sleep", "30"}})
	time.Sleep(100 * time.Millisecond)
	if err := proto.WriteMsg(h.ctl, &proto.Signal{ID: "k", Sig: "KILL"}); err != nil {
		t.Fatal(err)
	}
	e := h.exited()
	if e.Code != -1 || e.Signal != "KILL" {
		t.Fatalf("%+v", e)
	}
	readAll(t, st["stdout"])
}

func TestStdinEOFTerminatesCat(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "c", Kind: proto.KindExec, Argv: []string{"cat"}})
	st["stdin"].Write([]byte("hello"))
	st["stdin"].Close()
	if got := readAll(t, st["stdout"]); got != "hello" {
		t.Fatalf("stdout %q", got)
	}
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

func TestCloseStdinMessage(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "c", Kind: proto.KindExec, Argv: []string{"cat"}})
	proto.WriteMsg(h.ctl, &proto.CloseStdin{ID: "c"})
	readAll(t, st["stdout"])
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

func TestDuplicateAndBadSpawn(t *testing.T) {
	h := start(t)
	h.ready()
	h.spawn(&proto.Spawn{ID: "d", Kind: proto.KindExec, Argv: []string{"sleep", "30"}})
	proto.WriteMsg(h.ctl, &proto.Spawn{ID: "d", Kind: proto.KindExec, Argv: []string{"true"}})
	if _, ok := h.read().(*proto.Error); !ok {
		t.Fatal("want error for duplicate")
	}
	proto.WriteMsg(h.ctl, &proto.Spawn{ID: "n", Kind: proto.KindExec, Argv: []string{"/nonexistent/x"}})
	if e, ok := h.read().(*proto.Error); !ok || e.ID != "n" {
		t.Fatal("want error for bad exe")
	}
}

func TestGarbageControl(t *testing.T) {
	for name, raw := range map[string][]byte{
		"notjson":  append([]byte{0, 0, 0, 8}, "notjson!"...),
		"oversize": {0xff, 0xff, 0xff, 0xff},
		"zero":     {0, 0, 0, 0},
		"badtype":  append([]byte{0, 0, 0, 16}, `{"type":"exited"}`[:16]...),
	} {
		t.Run(name, func(t *testing.T) {
			h := start(t)
			h.ready()
			h.ctl.Write(raw)
			select {
			case err := <-h.runErr:
				if err == nil {
					t.Fatal("want error")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Run did not return")
			}
		})
	}
	t.Run("unexpected-type", func(t *testing.T) {
		h := start(t)
		h.ready()
		b := []byte(`{"type":"spawned","id":"x"}`)
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(b)))
		h.ctl.Write(append(l[:], b...))
		if err := <-h.runErr; err == nil {
			t.Fatal("want error")
		}
	})
}

func TestControlCloseKillsChildren(t *testing.T) {
	h := start(t)
	h.ready()
	pidFile := t.TempDir() + "/pid"
	h.spawn(&proto.Spawn{ID: "z", Kind: proto.KindExec, Argv: []string{"sh", "-c", "echo $$ > " + pidFile + "; exec sleep 30"}})
	var pid int
	for i := 0; i < 100; i++ {
		b, _ := os.ReadFile(pidFile)
		if p, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
			pid = p
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("no pid")
	}
	h.ctl.Close()
	select {
	case err := <-h.runErr:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
	if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
		t.Fatalf("child still alive: %v", err)
	}
}
