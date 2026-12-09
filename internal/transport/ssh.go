package transport

import (
	"context"
	"fmt"
	"io"
)

type sshTransport struct{ host string }

// NewSSH is an interface stub: Start always fails with "not implemented".
//
// SEAM: a later implementation will run `ssh <host> <wire> shim` and, when the
// remote has no wire binary, bootstrap it first (copy the matching static
// binary, verify it, then exec it) before returning the stdin/stdout pipe.
func NewSSH(host string) Transport { return &sshTransport{host: host} }

func (s *sshTransport) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	return nil, fmt.Errorf("ssh transport (%s): %w", s.host, errNotImplemented)
}
