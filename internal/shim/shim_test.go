//go:build linux

package shim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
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

// slowRead drains r in 32 KiB reads, sleeping delay between reads (throttle).
func slowRead(t *testing.T, r io.Reader, delay time.Duration) (int64, [32]byte) {
	t.Helper()
	hs := sha256.New()
	buf := make([]byte, 32*1024)
	var n int64
	for {
		k, err := r.Read(buf)
		hs.Write(buf[:k])
		n += int64(k)
		if err != nil {
			if err != io.EOF {
				t.Errorf("slow read: %v", err)
			}
			break
		}
		time.Sleep(delay)
	}
	var sum [32]byte
	copy(sum[:], hs.Sum(nil))
	return n, sum
}

func expectedSum(b byte, n int64) [32]byte {
	hs := sha256.New()
	chunk := bytes.Repeat([]byte{b}, 32*1024)
	for n > 0 {
		k := int64(len(chunk))
		if n < k {
			k = n
		}
		hs.Write(chunk[:k])
		n -= k
	}
	var sum [32]byte
	copy(sum[:], hs.Sum(nil))
	return sum
}

// 20 MiB read at ~1 MiB/s (32 KiB per 31 ms) after the child has already
// exited: far longer than the 2 s idle bound, yet every byte must arrive.
func TestSlowReaderNoOutputCut(t *testing.T) {
	const total = 20 << 20
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "s", Kind: proto.KindExec, Argv: []string{"sh", "-c", `head -c 20971520 /dev/zero | tr '\0' x`}})
	st["stdin"].Close()
	go io.Copy(io.Discard, st["stderr"])
	go io.Copy(io.Discard, st["events"])
	n, sum := slowRead(t, st["stdout"], 31*time.Millisecond)
	if n != total || sum != expectedSum('x', total) {
		t.Fatalf("got %d bytes (want %d) or checksum mismatch", n, total)
	}
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

func TestSlowReaderPTYNoOutputCut(t *testing.T) {
	h := start(t)
	h.ready()
	st := h.spawn(&proto.Spawn{ID: "sp", Kind: proto.KindPTY, Cols: 80, Rows: 24,
		Argv: []string{"sh", "-c", `head -c 4194304 /dev/zero | tr '\0' x; printf END`}})
	go io.Copy(io.Discard, st["events"])
	var got bytes.Buffer
	buf := make([]byte, 16*1024)
	for {
		k, err := st["pty"].Read(buf)
		got.Write(buf[:k])
		if err != nil {
			break
		}
		time.Sleep(31 * time.Millisecond) // ~512 KiB/s: > 8 s total
	}
	b := got.Bytes()
	// pty line discipline may translate; no newlines are emitted, so counts hold.
	if len(b) != 4<<20+3 || !bytes.HasSuffix(b, []byte("xEND")) || bytes.Count(b, []byte("x")) != 4<<20 {
		t.Fatalf("pty output: %d bytes", len(b))
	}
	if e := h.exited(); e.Code != 0 {
		t.Fatalf("%+v", e)
	}
}

// A descendant keeps an inherited pipe open and silent after the leader exits:
// the stream must still deliver data, FIN after ~2 s idle, then exited.
func testHeldPipe(t *testing.T, script, stream, want string) {
	h := start(t)
	h.ready()
	pidFile := t.TempDir() + "/pid"
	st := h.spawn(&proto.Spawn{ID: "b", Kind: proto.KindExec, Argv: []string{"sh", "-c", strings.ReplaceAll(script, "PIDFILE", pidFile)}})
	st["stdin"].Close()
	t0 := time.Now()
	go io.Copy(io.Discard, st["stderr"])
	var others sync.WaitGroup
	for _, name := range []string{"stdout", "events"} {
		if name == stream {
			continue
		}
		others.Add(1)
		go func() { defer others.Done(); io.Copy(io.Discard, st[name]) }()
	}
	if got := readAll(t, st[stream]); got != want {
		t.Fatalf("%s %q", stream, got)
	}
	e := h.exited()
	el := time.Since(t0)
	if e.Code != 0 {
		t.Fatalf("%+v", e)
	}
	if el < 1500*time.Millisecond || el > 5*time.Second {
		t.Fatalf("exited after %v, want ~2 s idle bound", el)
	}
	others.Wait()
	// Stray sleep: killed by the process-group kill on shutdown; ensure here.
	if b, err := os.ReadFile(pidFile); err == nil {
		if p, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
			syscall.Kill(p, syscall.SIGKILL)
		}
	}
}

func TestBackgroundDescendantHoldsStdout(t *testing.T) {
	testHeldPipe(t, "sleep 30 & echo $! > PIDFILE; echo hi", "stdout", "hi\n")
}

func TestBackgroundDescendantHoldsEvents(t *testing.T) {
	testHeldPipe(t, "sleep 30 >/dev/null 2>&1 3>&3 & echo $! > PIDFILE; echo '{}' >&3", "events", "{}\n")
}
