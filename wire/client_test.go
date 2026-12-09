package wire_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

// startMini starts a tiny JSON-RPC server on a unix socket. handler is called
// for every request line (on its own goroutine, so it may block) and writes
// raw lines with send.
func startMini(t *testing.T, handler func(req wire.Request, send func(v any))) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "wc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "w.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				wr := make(chan []byte, 64)
				go func() {
					for b := range wr {
						nc.Write(append(b, '\n'))
					}
				}()
				defer close(wr)
				send := func(v any) {
					b, _ := json.Marshal(v)
					wr <- b
				}
				br := bufio.NewReader(nc)
				for {
					l, err := br.ReadBytes('\n')
					if err != nil {
						return
					}
					var req wire.Request
					if json.Unmarshal(l, &req) != nil {
						continue
					}
					go handler(req, send)
				}
			}()
		}
	}()
	return path
}

func respond(send func(any), req wire.Request, result any) {
	b, _ := json.Marshal(result)
	send(wire.Response{JSONRPC: "2.0", ID: req.ID, Result: b})
}

func respondErr(send func(any), req wire.Request, code int, msg string) {
	send(wire.Response{JSONRPC: "2.0", ID: req.ID, Error: &wire.RPCError{Code: code, Message: msg}})
}

func dialMini(t *testing.T, path string) *wire.Client {
	t.Helper()
	c, err := wire.Dial(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestClientWait(t *testing.T) {
	var mu sync.Mutex
	var got wire.WaitParams
	path := startMini(t, func(req wire.Request, send func(any)) {
		if req.Method != wire.MethodWait {
			respondErr(send, req, wire.CodeMethodNotFound, "no")
			return
		}
		var p wire.WaitParams
		json.Unmarshal(req.Params, &p)
		if p.Session == "s1" {
			mu.Lock()
			got = p
			mu.Unlock()
		}
		if p.Session == "gone" {
			respondErr(send, req, wire.CodeNotFound, "session not found")
			return
		}
		snap := wire.Snapshot{Cols: 4, Rows: 1, Lines: []string{"done"}}.WithHash()
		respond(send, req, wire.WaitResult{Matched: true, Condition: "text", Snapshot: &snap})
	})
	c := dialMini(t, path)
	res, err := c.Wait(context.Background(), wire.WaitParams{Session: "s1", Text: "done", StableMS: 5, TimeoutMS: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Matched || res.TimedOut || res.Condition != "text" || res.Snapshot == nil || res.Snapshot.Lines[0] != "done" {
		t.Fatalf("%+v", res)
	}
	if res.Snapshot.Hash != res.Snapshot.ComputeHash() {
		t.Fatal("hash mismatch")
	}
	mu.Lock()
	defer mu.Unlock()
	if got.Session != "s1" || got.Text != "done" || got.StableMS != 5 || got.TimeoutMS != 1000 {
		t.Fatalf("params on the wire: %+v", got)
	}
	if _, err := c.Wait(context.Background(), wire.WaitParams{Session: "gone", Exited: true}); !errors.Is(err, wire.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestClientWaitContext(t *testing.T) {
	started := make(chan struct{}, 1)
	path := startMini(t, func(req wire.Request, send func(any)) { started <- struct{}{} /* never answers */ })
	c := dialMini(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Wait(ctx, wire.WaitParams{Session: "s1", Exited: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestClientSubscribeStreamSnapshot(t *testing.T) {
	var mu sync.Mutex
	var last wire.StreamSubParams
	lastParams := func() wire.StreamSubParams { mu.Lock(); defer mu.Unlock(); return last }
	path := startMini(t, func(req wire.Request, send func(any)) {
		switch req.Method {
		case wire.MethodStreamSubscribe:
			var params wire.StreamSubParams
			json.Unmarshal(req.Params, &params)
			mu.Lock()
			last = params
			mu.Unlock()
			if params.Snapshot && params.Stream != wire.StreamPTY {
				respondErr(send, req, wire.CodeInvalidParams, "snapshot needs pty")
				return
			}
			res := wire.SubResult{Subscription: 7}
			if params.Snapshot {
				s := wire.Snapshot{Cols: 5, Rows: 2, CursorX: 1, CursorY: 1, Lines: []string{"abc", "d"}}.WithHash()
				res.Snapshot = &s
			}
			respond(send, req, res)
			// data is sent right after the response, in the same write batch
			send(wire.Notification{JSONRPC: "2.0", Method: wire.NotifStreamData, Params: wire.StreamDataParams{Subscription: 7, Session: params.Session, Stream: params.Stream, Data: []byte("live")}})
			send(wire.Notification{JSONRPC: "2.0", Method: wire.NotifStreamEnd, Params: wire.StreamEndParams{Subscription: 7, Session: params.Session, Stream: params.Stream}})
		case wire.MethodUnsubscribe:
			respond(send, req, struct{}{})
		}
	})
	c := dialMini(t, path)
	ctx := context.Background()

	sub, err := c.SubscribeStream(ctx, "s1", wire.StreamPTY, wire.StreamOptions{Snapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	if !lastParams().Snapshot {
		t.Fatal("snapshot:true not sent")
	}
	if sub.Snapshot == nil || sub.Snapshot.Lines[1] != "d" || sub.Snapshot.CursorX != 1 || sub.Snapshot.Hash != sub.Snapshot.ComputeHash() {
		t.Fatalf("snapshot %+v", sub.Snapshot)
	}
	// The snapshot is available before any data; the data follows.
	select {
	case it := <-sub.C:
		if string(it.Data) != "live" {
			t.Fatalf("%+v", it)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no data")
	}
	if _, ok := <-sub.C; ok {
		t.Fatal("expected end")
	}

	// Without options: no snapshot, snapshot:false on the wire.
	sub2, err := c.SubscribeStream(ctx, "s1", wire.StreamStdout)
	if err != nil {
		t.Fatal(err)
	}
	if sub2.Snapshot != nil || lastParams().Snapshot {
		t.Fatalf("unexpected snapshot: %+v / %v", sub2.Snapshot, lastParams().Snapshot)
	}
	sub2.Close()

	if _, err := c.SubscribeStream(ctx, "s1", wire.StreamStdout, wire.StreamOptions{Snapshot: true}); !errors.Is(err, wire.ErrInvalid) {
		t.Fatalf("want ErrInvalid, got %v", err)
	}
}

func TestClientErrNotRecorded(t *testing.T) {
	path := startMini(t, func(req wire.Request, send func(any)) {
		respondErr(send, req, wire.CodeNotRecorded, "events were not recorded")
	})
	c := dialMini(t, path)
	_, err := c.SubscribeEvents(context.Background(), "s1", wire.EventFilter{FromSeq: 1})
	if !errors.Is(err, wire.ErrNotRecorded) {
		t.Fatalf("want ErrNotRecorded, got %v", err)
	}
	var re *wire.RPCError
	if !errors.As(err, &re) || re.Code != -32005 {
		t.Fatalf("%v", err)
	}
	if errors.Is(err, wire.ErrNotFound) || errors.Is(err, wire.ErrInvalid) {
		t.Fatal("must only match ErrNotRecorded")
	}
	if wire.CodeFor(err) != wire.CodeNotRecorded || wire.CodeFor(wire.ErrNotRecorded) != -32005 {
		t.Fatal("CodeFor")
	}
}
