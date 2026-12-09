package transport

import (
	"context"
	"fmt"
	"io"
	"os/exec"
)

type podman struct {
	container, wirePath, runtime string
}

// NewPodman returns a Transport that runs `<runtime> exec -i <container>
// <wirePath> shim` (never -t: the pipe must be 8-bit clean). runtime == ""
// detects podman, then docker. wirePath == "" means "/wire".
func NewPodman(container, wirePath, runtime string) Transport {
	if wirePath == "" {
		wirePath = "/wire"
	}
	return &podman{container: container, wirePath: wirePath, runtime: runtime}
}

func (p *podman) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	rt := p.runtime
	if rt == "" {
		for _, c := range []string{"podman", "docker"} {
			if _, err := exec.LookPath(c); err == nil {
				rt = c
				break
			}
		}
		if rt == "" {
			return nil, fmt.Errorf("transport: neither podman nor docker found in PATH")
		}
	}
	return startProc(ctx, rt, "exec", "-i", p.container, p.wirePath, "shim")
}
