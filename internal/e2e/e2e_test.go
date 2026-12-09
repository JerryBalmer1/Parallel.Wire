//go:build linux

// Package e2e runs the DONE MEANS scenarios against the real binary on the
// local transport: Manager + API socket in-process, `wire shim` as a child.
package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/jerrybalmer1/parallel.wire/internal/api"
	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/internal/transport"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

var wireBin string

func TestMain(m *testing.M) {
	dir, _ := os.MkdirTemp("", "wire-e2e")
	wireBin = filepath.Join(dir, "wire")
	cmd := exec.Command("go", "build", "-o", wireBin, "github.com/jerrybalmer1/parallel.wire/cmd/wire")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		os.Stderr.Write(out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type env struct {
	t     *testing.T
	state string
	mgr   *session.Manager
	cl    *wire.Client
	sock  string
}

func newEnv(t *testing.T, tr transport.Transport) *env {
	t.Helper()
	state := t.TempDir()
	mgr, err := session.NewManager(session.Options{StateDir: state, Transport: tr, TransportName: "local",
		KillGrace: time.Second, ExitDrain: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(t.TempDir(), "w.sock")
	ln, err := api.Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := api.NewServer(mgr, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Serve(ctx, ln)
	cl, err := wire.Dial(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close(); cancel(); srv.Close(); mgr.Close() })
	return &env{t: t, state: state, mgr: mgr, cl: cl, sock: sock}
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func (e *env) create(p session.CreateParams) session.Info {
	e.t.Helper()
	info, err := e.cl.Create(ctx(e.t), p)
	if err != nil {
		e.t.Fatal(err)
	}
	return info
}

func (e *env) waitDone(id string) session.Info {
	e.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		info, err := e.mgr.Get(id)
		if err == nil && info.State != session.StateRunning {
			return info
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.t.Fatal("session did not finish")
	return session.Info{}
}

func (e *env) file(id, name string) []byte {
	b, err := os.ReadFile(filepath.Join(e.state, "sessions", id, name))
	if err != nil {
		e.t.Fatalf("%s: %v", name, err)
	}
	return b
}

func collectEvents(t *testing.T, sub *wire.EventSubscription) []session.Envelope {
	t.Helper()
	var out []session.Envelope
	timeout := time.After(15 * time.Second)
	for {
		select {
		case ev, ok := <-sub.C:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-timeout:
			t.Fatal("event subscription did not end")
		}
	}
}

func local() transport.Transport { return transport.NewLocal(wireBin) }

// 1. exec
func TestExec(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}})
	done := e.waitDone(info.ID)
	if done.ExitCode == nil || *done.ExitCode != 3 {
		t.Fatalf("exit: %+v", done)
	}
	so, se := string(e.file(info.ID, "stdout.log")), string(e.file(info.ID, "stderr.log"))
	if !strings.Contains(so, "out") || strings.Contains(so, "err") {
		t.Fatalf("stdout %q", so)
	}
	if !strings.Contains(se, "err") || strings.Contains(se, "out") {
		t.Fatalf("stderr %q", se)
	}
	e.file(info.ID, "stdout.log.idx")
	e.file(info.ID, "stderr.log.idx")
}

func childEvents(evs []session.Envelope) []session.Envelope {
	var o []session.Envelope
	for _, ev := range evs {
		if ev.Origin == "child" {
			o = append(o, ev)
		}
	}
	return o
}

// 2. events (+4 replay)
func TestEventsAndReplay(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c",
		`echo "{\"type\":\"text\",\"stream\":\"build\",\"data\":\"hi\"}" >&3`}})
	e.waitDone(info.ID)

	// Filtered subscription (replayed from disk after exit).
	sub, err := e.cl.SubscribeEvents(ctx(t), info.ID, session.EventFilter{FromSeq: 1, Stream: "build"})
	if err != nil {
		t.Fatal(err)
	}
	got := collectEvents(t, sub)
	if len(got) != 1 || got[0].Origin != "child" || got[0].Type != "text" || got[0].Stream != "build" || string(got[0].Data) != `"hi"` {
		t.Fatalf("filtered: %+v", got)
	}
	// seq is 2: session.started is seq 1 (one gapless per-session seq
	// shared with daemon events).
	if got[0].Seq != 2 {
		t.Fatalf("seq %d", got[0].Seq)
	}
	if !bytes.Contains(e.file(info.ID, "events.ndjson"), []byte(`"stream":"build"`)) {
		t.Fatal("not in events.ndjson")
	}

	// 4. replay: all events from seq 1 are identical across two replays, gapless.
	var runs [2][]session.Envelope
	for i := range runs {
		s, err := e.cl.SubscribeEvents(ctx(t), info.ID, session.EventFilter{FromSeq: 1})
		if err != nil {
			t.Fatal(err)
		}
		runs[i] = collectEvents(t, s)
	}
	a, _ := json.Marshal(runs[0])
	b, _ := json.Marshal(runs[1])
	if string(a) != string(b) || len(runs[0]) < 3 {
		t.Fatalf("replay differs/short: %s", a)
	}
	for i, ev := range runs[0] {
		if ev.Seq != uint64(i+1) {
			t.Fatalf("gap at %d: %d", i, ev.Seq)
		}
	}
	if runs[0][0].Type != "session.started" || runs[0][len(runs[0])-1].Type != "session.exited" {
		t.Fatalf("lifecycle: %s", a)
	}
	// from_seq=2 starts at 2.
	s, _ := e.cl.SubscribeEvents(ctx(t), info.ID, session.EventFilter{FromSeq: 2})
	if r := collectEvents(t, s); len(r) != len(runs[0])-1 || r[0].Seq != 2 {
		t.Fatalf("from_seq=2: %+v", r)
	}
}

// 3. emit
func TestEmit(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "echo hello | " + wireBin + " emit --stream test"}})
	e.waitDone(info.ID)
	sub, _ := e.cl.SubscribeEvents(ctx(t), info.ID, session.EventFilter{FromSeq: 1, Stream: "test"})
	got := collectEvents(t, sub)
	if len(got) != 1 || got[0].Type != "text" || string(got[0].Data) != `"hello"` || got[0].Origin != "child" {
		t.Fatalf("%+v", got)
	}
}

// Live subscription (from_seq 0) sees events as they happen and ends at exit.
func TestLiveEvents(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c",
		`sleep 0.5; echo "{\"type\":\"text\",\"stream\":\"x\",\"data\":1}" >&3`}})
	sub, _ := e.cl.SubscribeEvents(ctx(t), info.ID, session.EventFilter{Stream: "x"})
	if got := collectEvents(t, sub); len(got) != 1 {
		t.Fatalf("%+v", got)
	}
}

// 5. pty
func TestPTY(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "pty", Argv: []string{"sh"}, Cols: 80, Rows: 24})
	ss, err := e.cl.SubscribeStream(ctx(t), info.ID, "pty")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.cl.Resize(ctx(t), info.ID, 100, 30); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if err := e.cl.Input(ctx(t), info.ID, []byte("stty size; exit\n")); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	timeout := time.After(15 * time.Second)
loop:
	for {
		select {
		case it, ok := <-ss.C:
			if !ok {
				break loop
			}
			buf.Write(it.Data)
		case <-timeout:
			t.Fatalf("timeout; got %q", buf.String())
		}
	}
	if !strings.Contains(buf.String(), "30 100") {
		t.Fatalf("output %q", buf.String())
	}
	e.waitDone(info.ID)
	snap, err := e.cl.Snapshot(ctx(t), info.ID)
	if err != nil || !strings.Contains(strings.Join(snap.Lines, "\n"), "30 100") {
		t.Fatalf("snapshot %+v %v", snap, err)
	}
	// pty.cast valid asciicast v2
	lines := strings.Split(strings.TrimSpace(string(e.file(info.ID, "pty.cast"))), "\n")
	var hdr struct{ Version, Width, Height int }
	if err := json.Unmarshal([]byte(lines[0]), &hdr); err != nil || hdr.Version != 2 || hdr.Width == 0 {
		t.Fatalf("header %q %v", lines[0], err)
	}
	last := -1.0
	var sawOut, sawResize bool
	for _, l := range lines[1:] {
		var ev []any
		if err := json.Unmarshal([]byte(l), &ev); err != nil || len(ev) != 3 {
			t.Fatalf("bad line %q", l)
		}
		ts, _ := ev[0].(float64)
		if ts < last {
			t.Fatal("time went backwards")
		}
		last = ts
		sawOut = sawOut || ev[1] == "o"
		sawResize = sawResize || ev[1] == "r"
	}
	if !sawOut || !sawResize || !strings.Contains(string(e.file(info.ID, "pty.cast")), "30 100") {
		t.Fatal("cast content")
	}
}

// 6. hostile shims
func hostileShim(behave func(srv *yamux.Session, ctl net.Conn)) transport.Transport {
	return transportFunc(func(ctx context.Context) (io.ReadWriteCloser, error) {
		a, b := net.Pipe()
		go func() {
			srv, err := yamux.Server(b, yamux.DefaultConfig())
			if err != nil {
				return
			}
			ctl, err := srv.Accept()
			if err != nil {
				return
			}
			if _, err := proto.ReadMsg(ctl); err != nil { // hello
				return
			}
			proto.WriteMsg(ctl, &proto.Hello{ProtoVersion: proto.Version})
			if _, err := proto.ReadMsg(ctl); err != nil { // spawn
				return
			}
			behave(srv, ctl)
			time.Sleep(3 * time.Second)
			b.Close()
		}()
		return a, nil
	})
}

type transportFunc func(context.Context) (io.ReadWriteCloser, error)

func (f transportFunc) Start(c context.Context) (io.ReadWriteCloser, error) { return f(c) }

func TestHostileShims(t *testing.T) {
	cases := map[string]func(srv *yamux.Session, ctl net.Conn){
		"inbound stream": func(srv *yamux.Session, ctl net.Conn) { srv.Open() },
		"1MiB frame": func(srv *yamux.Session, ctl net.Conn) {
			var h [4]byte
			binary.BigEndian.PutUint32(h[:], 1<<20)
			ctl.Write(append(h[:], make([]byte, 100)...))
		},
	}
	for name, behave := range cases {
		t.Run(name, func(t *testing.T) {
			var n atomic.Int32
			tr := transportFunc(func(c context.Context) (io.ReadWriteCloser, error) {
				if n.Add(1) == 1 {
					return hostileShim(behave).Start(c)
				}
				return local().Start(c)
			})
			e := newEnv(t, tr)
			start := time.Now()
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := e.cl.Create(cctx, session.CreateParams{Kind: "exec", Argv: []string{"true"}})
			if err == nil {
				t.Fatal("create on hostile shim succeeded")
			}
			if time.Since(start) > 5*time.Second {
				t.Fatalf("took %v", time.Since(start))
			}
			dn, _ := os.ReadFile(filepath.Join(e.state, "daemon.ndjson"))
			if !strings.Contains(string(dn), "protocol.violation") {
				t.Fatalf("daemon.ndjson: %q", dn)
			}
			// Daemon still serves: a new session on a fresh (good) shim.
			info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "exit 0"}})
			if d := e.waitDone(info.ID); d.ExitCode == nil || *d.ExitCode != 0 {
				t.Fatalf("%+v", d)
			}
		})
	}
}

// 7. slow subscriber never delays session exit.
func TestSlowSubscriber(t *testing.T) {
	e := newEnv(t, local())
	info := e.create(session.CreateParams{Kind: "exec", Argv: []string{"sh", "-c",
		`i=0; while [ $i -lt 3000 ]; do echo line$i; echo "{\"type\":\"text\",\"stream\":\"s\",\"data\":$i}" >&3; i=$((i+1)); done`}})
	// Never-read subscribers, direct and over the socket.
	if _, err := e.mgr.SubscribeStream(info.ID, "stdout"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.mgr.SubscribeEvents(info.ID, session.EventFilter{}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	done := e.waitDone(info.ID)
	if done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("%+v", done)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatalf("exit delayed: %v", time.Since(start))
	}
	// All events still recorded despite the stuck subscriber.
	if n := bytes.Count(e.file(info.ID, "events.ndjson"), []byte(`"stream":"s"`)); n != 3000 {
		t.Fatalf("recorded %d events", n)
	}
}
