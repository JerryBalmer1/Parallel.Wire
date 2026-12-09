package transport

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"time"
)

type podman struct {
	container, wirePath, runtime string
}

// preflightTimeout bounds the `<rt> exec <ctr> <wire> version` check.
const preflightTimeout = 15 * time.Second

// NewPodman returns a Transport that runs `<runtime> exec -i <container>
// <wirePath> shim` (never -t: the pipe must be 8-bit clean). runtime == ""
// detects podman, then docker; otherwise it is a name or a path. wirePath == ""
// means "/wire". Start first runs `<runtime> exec <container> <wirePath>
// version` so a missing runtime, container or shim surfaces as an error that
// includes the runtime's own stderr.
func NewPodman(container, wirePath, runtime string) Transport {
	if wirePath == "" {
		wirePath = "/wire"
	}
	return &podman{container: container, wirePath: wirePath, runtime: runtime}
}

func (p *podman) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	rt := p.runtime
	if rt == "" {
		var lastErr error
		for _, c := range []string{"podman", "docker"} {
			path, err := exec.LookPath(c)
			if err == nil {
				rt = path
				break
			}
			lastErr = err
		}
		if rt == "" {
			return nil, fmt.Errorf("transport: no container runtime found (tried podman, then docker, in PATH): %v", lastErr)
		}
	} else if path, err := exec.LookPath(rt); err != nil {
		return nil, fmt.Errorf("transport: container runtime %q not found (explicit runtime; tried it as a name in PATH and as a path): %v", rt, err)
	} else {
		rt = path
	}

	pctx, cancel := context.WithTimeout(ctx, preflightTimeout)
	defer cancel()
	out, err := exec.CommandContext(pctx, rt, "exec", p.container, p.wirePath, "version").CombinedOutput()
	if err != nil {
		text := capTail(string(out))
		if pctx.Err() != nil && ctx.Err() == nil {
			text = "preflight timed out after " + preflightTimeout.String() + "; " + text
		}
		return nil, fmt.Errorf("transport %s: cannot start shim in container %q (%s): %s (%v)",
			p.runtime0(rt), p.container, p.wirePath, text, err)
	}
	return startProc(ctx, rt, "exec", "-i", p.container, p.wirePath, "shim")
}

// runtime0 is the runtime name for messages: the user's value if given, else
// the detected binary path.
func (p *podman) runtime0(rt string) string {
	if p.runtime != "" {
		return p.runtime
	}
	return rt
}
