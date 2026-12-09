// Package transport starts a shim somewhere and returns the single byte pipe
// that carries the yamux connection. Session logic must not know which
// transport it is on. FROZEN: do not change the interface.
package transport

import (
	"context"
	"io"
)

// Transport starts a shim and returns its stdin/stdout as one pipe.
// Closing the returned ReadWriteCloser must terminate the shim (close its
// stdin and kill/reap the process it started). The pipe must be 8-bit clean.
type Transport interface {
	Start(ctx context.Context) (io.ReadWriteCloser, error)
}
