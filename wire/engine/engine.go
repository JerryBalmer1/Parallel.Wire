// Package engine runs Parallel.Wire sessions in-process: no daemon, no socket.
// An Engine owns one shim connection (started lazily over a Transport) and
// exposes the same operations as the socket client wire.Client, with the same
// names, parameters and result types, so code can switch between the two.
//
// Errors are the wire sentinels (wire.ErrNotFound, wire.ErrInvalid, ...);
// errors.Is works.
//
// Example: run a command through a Transport and read its stdout.
//
//	tr := engine.LocalTransport("") // or ContainerTransport, or PipeTransport
//	e, err := engine.New(engine.Options{StateDir: dir, Transport: tr})
//	if err != nil { ... }
//	defer e.Close()
//
//	info, err := e.Create(ctx, wire.CreateParams{
//		Kind: "exec", Argv: []string{"sh", "-c", "echo hi"}, Paused: true,
//	})
//	// Paused: the child runs, but its streams are held back until Start, so
//	// subscribing first cannot lose output.
//	sub, err := e.SubscribeStream(ctx, info.ID, "stdout")
//	if err := e.Start(ctx, info.ID); err != nil { ... }
//	for it := range sub.C { // closed at EOF
//		os.Stdout.Write(it.Data)
//	}
//
// A custom Transport (PipeTransport) only has to produce an 8-bit clean
// bidirectional byte pipe to a running `wire shim`; see Transport.
// This package imports no container library: the built-in container transport
// only executes the docker/podman CLI.
package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/internal/transport"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// Transport starts a shim somewhere and returns its stdin/stdout as one byte
// pipe that carries the shim protocol. Contract:
//
//   - The pipe must be 8-bit clean (no TTY, no newline translation, no
//     framing that alters bytes).
//   - Closing the returned ReadWriteCloser must terminate the remote shim
//     (close its stdin and kill/reap whatever was started); Close must be
//     idempotent and safe for concurrent use.
//   - Start must honour ctx: an already-cancelled ctx returns an error
//     promptly, and cancelling ctx after Start returned must make the pipe
//     fail (reads return an error); the built-in transports get this from
//     exec.CommandContext.
//
// The conformance suite in package transporttest checks these properties.
type Transport interface {
	Start(ctx context.Context) (io.ReadWriteCloser, error)
}

type pipeTransport struct {
	open func(ctx context.Context) (io.ReadWriteCloser, error)
}

func (p pipeTransport) Start(ctx context.Context) (io.ReadWriteCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.open == nil {
		return nil, errors.New("engine: PipeTransport: nil open function")
	}
	return p.open(ctx)
}

// PipeTransport adapts a function that opens the pipe to a running shim (for
// example an SSH channel or an in-process pair). Each call to open must
// return a fresh pipe; see Transport for the contract it must satisfy.
func PipeTransport(open func(ctx context.Context) (io.ReadWriteCloser, error)) Transport {
	return pipeTransport{open: open}
}

type named struct {
	Transport
	n string
}

func (n named) name() string { return n.n }

// LocalTransport runs `<exe> shim` as a child process (Linux only for the
// shim itself). exe == "" means the current executable.
func LocalTransport(exe string) Transport {
	return named{transport.NewLocal(exe), "local"}
}

// ContainerOptions configures ContainerTransport.
type ContainerOptions struct {
	Container string // container name or id
	WirePath  string // path of the wire binary inside the container; "" = /wire
	Runtime   string // docker/podman name or path; "" = detect podman, then docker
	// PushShim copies the matching linux wire binary into the container at
	// WirePath before the shim starts (no bind mount needed), skipping the copy
	// when the binary there already reports the same version.
	PushShim bool
	// ShimDir is where the linux binaries are looked up when PushShim is set;
	// "" = next to the running executable.
	ShimDir string
}

// ContainerTransport runs `<runtime> exec -i <container> <wire> shim`. Start
// first checks `<wire> version --json` and fails clearly on a missing
// container, an old binary or a protocol version mismatch. It only executes
// the runtime CLI; no container library is linked.
func ContainerTransport(o ContainerOptions) Transport {
	return named{transport.NewContainerConfig(transport.ContainerConfig{
		Container: o.Container, WirePath: o.WirePath, Runtime: o.Runtime, PushShim: o.PushShim, ShimDir: o.ShimDir,
	}), "container"}
}

// Options configures an Engine; fields map 1:1 onto the daemon's options.
type Options struct {
	StateDir  string    // required; sessions are recorded under it
	Transport Transport // required
	// TransportName is stamped into events and Info.Transport. Empty: "local"
	// or "container" for the built-in transports, "pipe" otherwise.
	TransportName string
	Logger        *slog.Logger
	MaxSessions   int           // running sessions; default 256
	SubBuffer     int           // per-subscriber buffer in items; default 256
	KillGrace     time.Duration // default 5s
	ExitDrain     time.Duration // default 5s
	MaxFinished   int           // 0 = default 256, <0 = unlimited
	FinishedTTL   time.Duration // 0 = default 10m, <0 = unlimited
	Record        wire.RecordOptions
}

// Engine is an in-process session engine. All methods are safe for
// concurrent use.
type Engine struct {
	m *session.Manager
}

// New creates an Engine. The shim is started lazily on the first Create.
func New(o Options) (*Engine, error) {
	if o.Transport == nil {
		return nil, fmt.Errorf("%w: nil Transport", wire.ErrInvalid)
	}
	name := o.TransportName
	if name == "" {
		name = "pipe"
		if n, ok := o.Transport.(interface{ name() string }); ok {
			name = n.name()
		}
	}
	m, err := session.NewManager(session.Options{
		StateDir: o.StateDir, Transport: o.Transport, TransportName: name,
		Logger: o.Logger, MaxSessions: o.MaxSessions, SubBuffer: o.SubBuffer,
		KillGrace: o.KillGrace, ExitDrain: o.ExitDrain, MaxFinished: o.MaxFinished,
		FinishedTTL: o.FinishedTTL, Record: o.Record,
	})
	if err != nil {
		return nil, err
	}
	return &Engine{m: m}, nil
}

// Close kills all sessions, closes the transport pipe (which ends the remote
// shim) and waits for the engine's goroutines. Idempotent.
func (e *Engine) Close() error { return e.m.Close() }

// Create starts a session.
func (e *Engine) Create(ctx context.Context, p wire.CreateParams) (wire.Info, error) {
	return e.m.Create(ctx, p)
}

// List returns sessions, newest first.
func (e *Engine) List(ctx context.Context, opts ...wire.ListOptions) ([]wire.Info, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o wire.ListOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	return e.m.List(o), nil
}

// Get returns one session's Info.
func (e *Engine) Get(ctx context.Context, id string) (wire.Info, error) {
	if err := ctx.Err(); err != nil {
		return wire.Info{}, err
	}
	return e.m.Get(id)
}

// Kill sends sig ("TERM", "KILL", ...; "" = KILL) to a session.
func (e *Engine) Kill(ctx context.Context, id, sig string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.m.Kill(id, sig)
}

// Input writes to the pty (pty) or stdin (exec).
func (e *Engine) Input(ctx context.Context, id string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.m.Input(id, data)
}

// Resize resizes a pty session.
func (e *Engine) Resize(ctx context.Context, id string, cols, rows int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.m.Resize(id, cols, rows)
}

// Snapshot returns the screen of a pty session.
func (e *Engine) Snapshot(ctx context.Context, id string) (wire.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return wire.Snapshot{}, err
	}
	return e.m.Snapshot(id)
}

// CloseStdin closes an exec session's stdin.
func (e *Engine) CloseStdin(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.m.CloseStdin(id)
}

// Start releases a session created with CreateParams.Paused.
func (e *Engine) Start(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.m.Start(id)
}

// StreamSubscription delivers stream output on C. C is closed when the stream
// ends or after Close.
type StreamSubscription struct {
	C <-chan wire.StreamItem
	// Snapshot is the screen the subscription starts after; set only with
	// wire.StreamOptions{Snapshot: true}.
	Snapshot *wire.Snapshot
	close    func()
}

// Close ends the subscription and closes C. Idempotent.
func (s *StreamSubscription) Close() { s.close() }

// SubscribeStream subscribes to pty|stdout|stderr output of a session. With
// StreamOptions{Snapshot: true} (pty only) the subscription also carries the
// current screen and continues exactly after it.
func (e *Engine) SubscribeStream(ctx context.Context, sess, stream string, opts ...wire.StreamOptions) (*StreamSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var o wire.StreamOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Snapshot {
		sub, snap, err := e.m.SubscribeStreamSnapshot(sess, stream)
		if err != nil {
			return nil, err
		}
		return &StreamSubscription{C: sub.C, Snapshot: snap, close: sub.Close}, nil
	}
	sub, err := e.m.SubscribeStream(sess, stream)
	if err != nil {
		return nil, err
	}
	return &StreamSubscription{C: sub.C, close: sub.Close}, nil
}

// EventSubscription delivers events on C. C is closed after the session ends
// and all events were delivered, or after Close.
type EventSubscription struct {
	C     <-chan wire.Envelope
	close func()
}

// Close ends the subscription. Idempotent.
func (s *EventSubscription) Close() { s.close() }

// SubscribeEvents subscribes to a session's events (with optional replay).
func (e *Engine) SubscribeEvents(ctx context.Context, sess string, f wire.EventFilter) (*EventSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sub, err := e.m.SubscribeEvents(sess, f)
	if err != nil {
		return nil, err
	}
	return &EventSubscription{C: sub.C, close: sub.Close}, nil
}

// Wait blocks until a condition of p holds, the session ends or the timeout
// elapses; if ctx ends first it returns ctx.Err().
func (e *Engine) Wait(ctx context.Context, p wire.WaitParams) (wire.WaitResult, error) {
	return e.m.Wait(ctx, p)
}
