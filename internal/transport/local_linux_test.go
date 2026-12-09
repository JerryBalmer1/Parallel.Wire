//go:build linux

package transport

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/shim"
)

// The test binary re-execs itself as `<exe> shim` (TestMain) so NewLocal is
// exercised against the real shim.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "shim" && os.Getenv("WIRE_TEST_AS_SHIM") == "1" {
		if err := shim.Run(context.Background(), os.Stdin, os.Stdout); err != nil {
			os.Stderr.WriteString("shim: " + err.Error() + "\n")
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestLocalTransport(t *testing.T) {
	t.Setenv("WIRE_TEST_AS_SHIM", "1")
	conn, err := NewLocal(os.Args[0]).Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	sess, err := yamux.Client(conn, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := sess.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	ctl.SetDeadline(time.Now().Add(10 * time.Second))
	if err := proto.WriteMsg(ctl, &proto.Hello{ProtoVersion: proto.Version}); err != nil {
		t.Fatal(err)
	}
	m, err := proto.ReadMsg(ctl)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m.(*proto.Hello); !ok {
		t.Fatalf("got %T", m)
	}
	done := make(chan struct{})
	go func() { conn.Close(); conn.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung")
	}
}

func TestSSHStub(t *testing.T) {
	if _, err := NewSSH("h").Start(context.Background()); err == nil {
		t.Fatal("want error")
	}
}

func TestPodmanMissingRuntime(t *testing.T) {
	if _, err := NewContainer("c", "", "/nonexistent-runtime").Start(context.Background()); err == nil {
		t.Fatal("want error")
	}
}
