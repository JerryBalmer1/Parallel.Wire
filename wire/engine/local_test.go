//go:build linux

package engine_test

import (
	"context"
	"os"
	"testing"

	"github.com/jerrybalmer1/parallel.wire/internal/shim"
	"github.com/jerrybalmer1/parallel.wire/wire/engine"
	"github.com/jerrybalmer1/parallel.wire/wire/engine/transporttest"
)

// The test binary re-execs itself as `<exe> shim` so LocalTransport talks to
// the real shim.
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

func TestLocalTransportConformance(t *testing.T) {
	t.Setenv("WIRE_TEST_AS_SHIM", "1")
	transporttest.Run(t, func(t *testing.T) engine.Transport {
		return engine.LocalTransport(os.Args[0])
	})
}
