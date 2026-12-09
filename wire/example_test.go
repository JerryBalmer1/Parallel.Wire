package wire_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/jerrybalmer1/parallel.wire/internal/api"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// fakeDaemon stands in for the session manager: the example needs a daemon
// but must not start real processes.
type fakeDaemon struct{ session.Service }

func (fakeDaemon) Create(_ context.Context, p wire.CreateParams) (wire.Info, error) {
	return wire.Info{ID: "s1", Kind: p.Kind, Argv: p.Argv, State: wire.StateRunning}, nil
}

func (fakeDaemon) SubscribeStream(id, stream string) (*session.StreamSub, error) {
	ch := make(chan wire.StreamItem, 1)
	ch <- wire.StreamItem{Data: []byte("hello\n")}
	close(ch) // the child exited: the stream ends
	return &session.StreamSub{C: ch, Close: func() {}}, nil
}

// startFakeDaemon serves fakeDaemon on a temporary unix socket.
func startFakeDaemon() (path string, stop func()) {
	dir, err := os.MkdirTemp("", "wx")
	if err != nil {
		log.Fatal(err)
	}
	path = filepath.Join(dir, "wire.sock")
	ln, err := api.Listen(path)
	if err != nil {
		log.Fatal(err)
	}
	srv := api.NewServer(fakeDaemon{}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { srv.Serve(ctx, ln); close(done) }()
	return path, func() { cancel(); <-done; os.RemoveAll(dir) }
}

func ExampleClient_Create() {
	path, stop := startFakeDaemon() // real code: wire.DefaultSocketPath()
	defer stop()

	ctx := context.Background()
	c, err := wire.Dial(ctx, path)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	info, err := c.Create(ctx, wire.CreateParams{Kind: wire.KindExec, Argv: []string{"echo", "hello"}})
	if err != nil {
		log.Fatal(err)
	}
	sub, err := c.SubscribeStream(ctx, info.ID, wire.StreamStdout)
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	for it := range sub.C { // closed when the stream ends
		fmt.Print(string(it.Data))
	}
	// Output: hello
}

// ExampleClient_Wait shows how to wait for a pty screen to settle after sending
// input. It is compile-only: it needs a running daemon with a pty session.
func ExampleClient_Wait() {
	ctx := context.Background()
	c, err := wire.Dial(ctx, wire.DefaultSocketPath())
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	if err := c.Input(ctx, "my-session", []byte("make test\r")); err != nil {
		log.Fatal(err)
	}
	// Return as soon as the screen shows "ok" or has been still for 500 ms,
	// but give up after 30 s. The daemon evaluates this on screen changes.
	res, err := c.Wait(ctx, wire.WaitParams{
		Session:   "my-session",
		Text:      "ok",
		StableMS:  500,
		TimeoutMS: 30000,
	})
	if err != nil {
		log.Fatal(err)
	}
	switch {
	case res.Matched:
		fmt.Println("condition:", res.Condition) // "text" or "stable"
	case res.TimedOut:
		fmt.Println("timed out")
	default:
		fmt.Println("session ended")
	}
	if res.Snapshot != nil {
		fmt.Println(res.Snapshot.Lines) // the screen at return time
	}
}
