//go:build linux

package engine

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/shim"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// inProc runs the real shim in this process over two os.Pipes.
type inProc struct {
	r      *os.File // client reads shim output
	w      *os.File // client writes shim input
	once   sync.Once
	done   chan struct{}
	cancel context.CancelFunc
}

func (p *inProc) Read(b []byte) (int, error)  { return p.r.Read(b) }
func (p *inProc) Write(b []byte) (int, error) { return p.w.Write(b) }
func (p *inProc) Close() error {
	p.once.Do(func() {
		p.w.Close() // shim sees EOF on stdin and exits
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			p.cancel()
			<-p.done
		}
		p.r.Close()
	})
	return nil
}

func openInProc(ctx context.Context) (io.ReadWriteCloser, error) {
	inR, inW, err := os.Pipe() // client -> shim
	if err != nil {
		return nil, err
	}
	outR, outW, err := os.Pipe() // shim -> client
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, err
	}
	sctx, cancel := context.WithCancel(context.Background())
	p := &inProc{r: outR, w: inW, done: make(chan struct{}), cancel: cancel}
	go func() {
		defer close(p.done)
		_ = shim.Run(sctx, inR, outW)
		inR.Close()
		outW.Close()
	}()
	return p, nil
}

func TestInProcessShimExec(t *testing.T) {
	e, err := New(Options{StateDir: t.TempDir(), Transport: PipeTransport(openInProc)})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	info, err := e.Create(ctx, wire.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "echo hi"}, Paused: true})
	if err != nil {
		t.Fatal(err)
	}
	if info.Transport != "pipe" {
		t.Errorf("Info.Transport = %q, want pipe", info.Transport)
	}
	sub, err := e.SubscribeStream(ctx, info.ID, "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := e.Start(ctx, info.ID); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for {
		select {
		case it, ok := <-sub.C:
			if !ok {
				if out.String() != "hi\n" {
					t.Fatalf("stdout = %q, want %q", out.String(), "hi\n")
				}
				_, err := e.Get(ctx, info.ID)
				if err != nil {
					t.Fatal(err)
				}
				if l, err := e.List(ctx); err != nil || len(l) != 1 {
					t.Fatalf("List: %v %v", l, err)
				}
				if _, err := e.Get(ctx, "nope"); !errors.Is(err, wire.ErrNotFound) {
					t.Fatalf("Get unknown: %v", err)
				}
				return
			}
			out.Write(it.Data)
		case <-ctx.Done():
			t.Fatalf("timeout; stdout so far %q", out.String())
		}
	}
}
