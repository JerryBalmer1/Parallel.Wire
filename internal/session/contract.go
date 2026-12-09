package session

// FROZEN CONTRACT between lane B (implements Service in Manager) and lane C
// (internal/api and cmd/wire consume Service). Do not change signatures
// without the lead's approval. Lane B may add things in other files.

import (
	"context"
	"encoding/json"
	"time"
)

// Session states.
const (
	StateRunning = "running"
	StateExited  = "exited"
	StateKilled  = "killed" // killed via session.kill, or its connection died
)

// Event origins.
const (
	OriginChild  = "child"
	OriginDaemon = "daemon"
)

// Daemon-generated event types.
const (
	EvSessionStarted    = "session.started"
	EvSessionExited     = "session.exited"
	EvSessionKilled     = "session.killed"
	EvProtocolViolation = "protocol.violation"
	EvInvalidEvent      = "wire.invalid_event"
	EvDropped           = "wire.dropped"
)

// CreateParams describes a new session. ID is optional (daemon generates one).
type CreateParams struct {
	ID   string   `json:"id,omitempty"`
	Kind string   `json:"kind"` // "exec" | "pty"
	Argv []string `json:"argv"`
	Env  []string `json:"env,omitempty"`
	Cwd  string   `json:"cwd,omitempty"`
	Cols int      `json:"cols,omitempty"`
	Rows int      `json:"rows,omitempty"`
}

// Info is the public description of a session.
type Info struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Argv      []string  `json:"argv"`
	Transport string    `json:"transport"`
	State     string    `json:"state"`
	ExitCode  *int      `json:"exit_code,omitempty"`
	Signal    string    `json:"signal,omitempty"`
	Cols      int       `json:"cols,omitempty"`
	Rows      int       `json:"rows,omitempty"`
	Started   time.Time `json:"started"`
	Ended     time.Time `json:"ended,omitempty"`
}

// Envelope is the event record the daemon owns. Seq is per session,
// monotonic and gapless, shared by child and daemon origin events.
// A child's claimed identity/seq/time is never trusted: the daemon stamps them.
type Envelope struct {
	Seq       uint64          `json:"seq"`
	TS        time.Time       `json:"ts"`
	Session   string          `json:"session"`
	Transport string          `json:"transport"`
	Origin    string          `json:"origin"`
	Type      string          `json:"type"`
	Stream    string          `json:"stream,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

// EventFilter selects events. FromSeq 0 means "live only, no replay";
// FromSeq >= 1 replays from events.ndjson starting at that seq and then
// continues live with no gap and no duplicate. Empty Stream/Type = no filter.
type EventFilter struct {
	FromSeq uint64
	Stream  string
	Type    string
}

// StreamItem is one delivery to a byte-stream subscriber. If Dropped > 0 the
// item is a wire.dropped marker: Dropped bytes' worth of backlog (count of
// chunks dropped) was discarded for this slow subscriber and Data is empty.
type StreamItem struct {
	Data    []byte
	Dropped uint64
}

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

// Snapshot is a text rendering of a pty session's screen.
type Snapshot struct {
	Cols    int      `json:"cols"`
	Rows    int      `json:"rows"`
	CursorX int      `json:"cursor_x"`
	CursorY int      `json:"cursor_y"`
	Lines   []string `json:"lines"` // Rows lines, trailing spaces trimmed
}

// Service is everything the API layer needs from the daemon core.
// Errors for unknown sessions etc. should wrap ErrNotFound / ErrInvalid.
type Service interface {
	Create(ctx context.Context, p CreateParams) (Info, error)
	List() []Info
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
