package engine

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

type nopRWC struct{ io.ReadWriter }

func (nopRWC) Close() error { return nil }

func TestPipeTransport(t *testing.T) {
	calls := 0
	want := errors.New("boom")
	tr := PipeTransport(func(ctx context.Context) (io.ReadWriteCloser, error) {
		calls++
		if calls == 2 {
			return nil, want
		}
		return nopRWC{}, nil
	})
	if c, err := tr.Start(context.Background()); err != nil || c == nil {
		t.Fatalf("Start: %v %v", c, err)
	}
	if _, err := tr.Start(context.Background()); !errors.Is(err, want) {
		t.Fatalf("want open's error, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n := calls
	if _, err := tr.Start(ctx); !errors.Is(err, context.Canceled) || calls != n {
		t.Fatalf("pre-cancelled: err=%v, open called=%v", err, calls != n)
	}
	if _, err := PipeTransport(nil).Start(context.Background()); err == nil {
		t.Fatal("nil open must fail")
	}
}

func TestTransportNames(t *testing.T) {
	for tr, want := range map[Transport]string{
		LocalTransport(""):                     "local",
		ContainerTransport(ContainerOptions{}): "container",
	} {
		if n, ok := tr.(interface{ name() string }); !ok || n.name() != want {
			t.Errorf("%T: name want %q", tr, want)
		}
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(Options{StateDir: t.TempDir()}); !errors.Is(err, wire.ErrInvalid) {
		t.Fatalf("nil transport: %v", err)
	}
	if _, err := New(Options{Transport: LocalTransport("")}); err == nil {
		t.Fatal("empty StateDir must fail")
	}
}
