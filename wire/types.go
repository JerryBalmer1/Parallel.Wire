// Package wire is the public Go API of Parallel.Wire: the shared types of the
// daemon's JSON-RPC API and a client for it. It depends only on the standard
// library, so other modules can import it without pulling in the daemon.
package wire

import (
	"encoding/json"
	"errors"
	"time"
)

// Session states.
const (
	StateRunning = "running"
	StateExited  = "exited"
	// StateKilled means the DAEMON itself ended the session (see the Kill*
	// reasons); a signal sent with Kill never makes a session killed.
	StateKilled = "killed"
)

// Session kinds.
const (
	KindExec = "exec"
	KindPTY  = "pty"
)

// Byte stream names for SubscribeStream.
const (
	StreamPTY    = "pty"
	StreamStdout = "stdout"
	StreamStderr = "stderr"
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
	EvSessionSignaled   = "session.signaled" // a signal was delivered via Kill; state unchanged
	EvSessionKilled     = "session.killed"
	EvProtocolViolation = "protocol.violation"
	EvInvalidEvent      = "wire.invalid_event"
	EvDropped           = "wire.dropped"
)

// session.killed reasons: the daemon itself ended the session.
const (
	KillTimeout           = "kill_timeout"
	KillConnectionLost    = "connection_lost"
	KillProtocolViolation = "protocol_violation"
	KillDaemonRestart     = "daemon_restart"
	KillSpawnFailed       = "spawn_failed" // spawn error/timeout, cancelled create, setup failure
)

// Sentinel errors. Errors returned by the client wrap these, so use errors.Is.
var (
	ErrNotFound   = errors.New("session: not found")
	ErrInvalid    = errors.New("session: invalid argument")
	ErrNotRunning = errors.New("session: not running")
	ErrLimit      = errors.New("session: limit reached")
	ErrClosed     = errors.New("session: manager closed")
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
	// Paused creates the session but holds back its byte streams until Start is
	// called, so a client can subscribe before any output flows. The child is
	// already running (its output waits in pipe buffers). If Start is not called
	// within 8 s the daemon ends the session (kill_timeout).
	Paused bool `json:"paused,omitempty"`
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
// monotonic and gapless, shared by child and daemon origin events
// (session.started is seq 1). A child's claimed identity/seq/time is never
// trusted: the daemon stamps them.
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
// FromSeq >= 1 replays from the session's event log starting at that seq and
// then continues live with no gap and no duplicate. Empty Stream/Type = no filter.
type EventFilter struct {
	FromSeq uint64
	Stream  string
	Type    string
}

// StreamItem is one delivery to a byte-stream subscriber. If Dropped > 0 the
// item is a wire.dropped marker: that many chunks of backlog were discarded
// for this slow subscriber and Data is empty.
type StreamItem struct {
	Data    []byte
	Dropped uint64
}

// Snapshot is a text rendering of a pty session's screen.
type Snapshot struct {
	Cols    int      `json:"cols"`
	Rows    int      `json:"rows"`
	CursorX int      `json:"cursor_x"`
	CursorY int      `json:"cursor_y"`
	Lines   []string `json:"lines"` // Rows lines, trailing spaces trimmed
}

// ListOptions are the optional parameters of session.list. By default only
// in-memory sessions are listed; All also lists sessions only on disk.
// Limit > 0 caps the result (newest first).
type ListOptions struct {
	All   bool `json:"all,omitempty"`
	Limit int  `json:"limit,omitempty"`
}
