package session

// CONTRACT between the daemon core (Manager implements Service) and
// internal/api (consumes Service). The shared data types live in the public
// package wire; this package keeps its historical names as aliases.

import (
	"context"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

// Session states.
const (
	StateRunning = wire.StateRunning
	StateExited  = wire.StateExited
	StateKilled  = wire.StateKilled
)

// Event origins.
const (
	OriginChild  = wire.OriginChild
	OriginDaemon = wire.OriginDaemon
)

// Daemon-generated event types.
const (
	EvSessionStarted    = wire.EvSessionStarted
	EvSessionExited     = wire.EvSessionExited
	EvSessionSignaled   = wire.EvSessionSignaled
	EvSessionKilled     = wire.EvSessionKilled
	EvProtocolViolation = wire.EvProtocolViolation
	EvInvalidEvent      = wire.EvInvalidEvent
	EvDropped           = wire.EvDropped
)

// session.killed reasons.
const (
	KillTimeout           = wire.KillTimeout
	KillConnectionLost    = wire.KillConnectionLost
	KillProtocolViolation = wire.KillProtocolViolation
	KillDaemonRestart     = wire.KillDaemonRestart
	KillSpawnFailed       = wire.KillSpawnFailed
)

// Shared types (aliases of the public wire package).
type (
	CreateParams = wire.CreateParams
	Info         = wire.Info
	Envelope     = wire.Envelope
	EventFilter  = wire.EventFilter
	StreamItem   = wire.StreamItem
	Snapshot     = wire.Snapshot
	ListOptions  = wire.ListOptions
)

// StreamSub is a live byte-stream subscription. C is closed when the stream
// ends (EOF) or after Close. Close is idempotent.
type StreamSub struct {
	C     <-chan StreamItem
	Close func()
}

// EventSub is an event subscription. On overflow the subscriber's backlog is
// dropped and an Envelope{Origin: daemon, Type: "wire.dropped",
// Data: {"count":N}} (Seq 0) is delivered. C closes after the session ends and
// all events were delivered, or after Close.
type EventSub struct {
	C     <-chan Envelope
	Close func()
}

// Service is everything the API layer needs from the daemon core.
// Errors for unknown sessions etc. should wrap ErrNotFound / ErrInvalid.
type Service interface {
	Create(ctx context.Context, p CreateParams) (Info, error)
	// List returns in-memory sessions (newest first); All also includes sessions
	// only on disk. Limit > 0 caps the result.
	List(o ListOptions) []Info
	Get(id string) (Info, error)
	// Kill sends sig (e.g. "TERM", "KILL") to the session; "" means KILL.
	Kill(id, sig string) error
	// Input writes to the pty stream (pty) or stdin (exec).
	Input(id string, data []byte) error
	CloseStdin(id string) error
	Resize(id string, cols, rows int) error
	Snapshot(id string) (Snapshot, error)
	// SubscribeStream: stream is pty|stdout|stderr (output side only).
	SubscribeStream(id, stream string) (*StreamSub, error)
	SubscribeEvents(id string, f EventFilter) (*EventSub, error)
	Close() error
}
