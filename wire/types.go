// Package wire is the public Go API of Parallel.Wire: the shared types of the
// daemon's JSON-RPC API and a client for it. It depends only on the standard
// library, so other modules can import it without pulling in the daemon.
package wire

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	KillSpawnFailed       = "spawn_failed"  // spawn error/timeout, cancelled create, setup failure
	KillStartTimeout      = "start_timeout" // a Paused session was never started
)

// Sentinel errors. Errors returned by the client wrap these, so use errors.Is.
var (
	ErrNotFound   = errors.New("session: not found")
	ErrInvalid    = errors.New("session: invalid argument")
	ErrNotRunning = errors.New("session: not running")
	ErrLimit      = errors.New("session: limit reached")
	ErrClosed     = errors.New("session: manager closed")
	// ErrNotRecorded: the requested data (event replay, a snapshot rebuilt from
	// disk) was not recorded because the session was created with that part of
	// CreateParams.Record switched off.
	ErrNotRecorded = errors.New("session: not recorded")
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
	// within 8 s the daemon ends the session (start_timeout).
	Paused bool `json:"paused,omitempty"`
	// Record selects what is written to disk for this session. nil, or a nil
	// field, takes the daemon-wide default (output true, input false, events true).
	Record *RecordOptions `json:"record,omitempty"`
}

// RecordOptions selects which parts of a session are recorded. A nil field
// means "daemon default". Use Bool to set one.
type RecordOptions struct {
	// Output: pty.cast "o" records (pty) or stdout.log/stderr.log (exec).
	// Off: live streams and snapshots still work, nothing is written.
	Output *bool `json:"output,omitempty"`
	// Input: pty.cast "i" records (pty) or stdin.log + stdin.log.idx (exec).
	// Input is never recorded unless asked.
	Input *bool `json:"input,omitempty"`
	// Events: events.ndjson. Off: live events still work, but replay
	// (EventFilter.FromSeq >= 1, including the disk fallback) fails with ErrNotRecorded.
	Events *bool `json:"events,omitempty"`
}

// Recorded states which parts of a session were recorded (resolved options).
// It is part of Info and therefore of meta.json.
type Recorded struct {
	Output bool `json:"output"`
	Input  bool `json:"input"`
	Events bool `json:"events"`
}

// DefaultRecorded is the built-in default: output and events on, input off.
func DefaultRecorded() Recorded { return Recorded{Output: true, Input: false, Events: true} }

// Bool returns &b, for filling RecordOptions fields.
func Bool(b bool) *bool { return &b }

// Resolve applies r on top of def: nil fields keep def's value.
func (r *RecordOptions) Resolve(def Recorded) Recorded {
	if r == nil {
		return def
	}
	if r.Output != nil {
		def.Output = *r.Output
	}
	if r.Input != nil {
		def.Input = *r.Input
	}
	if r.Events != nil {
		def.Events = *r.Events
	}
	return def
}

// VersionInfo is the output of `wire version --json`.
type VersionInfo struct {
	Version      string `json:"version"`
	ProtoVersion int    `json:"proto_version"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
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
	// Record states which parts were recorded. nil only in meta.json written by
	// an older daemon (treat as DefaultRecorded).
	Record *Recorded `json:"record,omitempty"`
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
	// Hash is ComputeHash of this snapshot, set by the daemon.
	Hash string `json:"hash,omitempty"`
}

// ComputeHash is the hex sha256 over the lines and the cursor: every line
// followed by a newline byte, then the bytes 0x00 "cursor:<x>,<y>". Cols and
// Rows are not hashed.
func (s Snapshot) ComputeHash() string {
	h := sha256.New()
	for _, l := range s.Lines {
		h.Write([]byte(l))
		h.Write([]byte{0x0a})
	}
	fmt.Fprintf(h, "\x00cursor:%d,%d", s.CursorX, s.CursorY)
	return hex.EncodeToString(h.Sum(nil))
}

// WithHash returns s with Hash set.
func (s Snapshot) WithHash() Snapshot { s.Hash = s.ComputeHash(); return s }

// Limits of session.wait.
const (
	MaxWaitRegex       = 1024             // bytes of the RE2 source
	DefaultWaitTimeout = 30 * time.Second // timeout_ms 0
	MaxWaitTimeout     = 10 * time.Minute // larger values are ErrInvalid
)

// WaitParams are the parameters of session.wait. At least one condition
// (Text, Regex, StableMS > 0, HashNot, Exited) is required; the wait ends at
// the first one that holds (OR). Text, Regex, StableMS and HashNot need a pty
// session (ErrInvalid otherwise); Exited works for exec and pty.
//
// Text is a substring of the screen text (the Snapshot lines joined by a newline);
// Regex is RE2 (at most MaxWaitRegex bytes) matched against that same text.
// StableMS: the screen has not changed for that many ms (measured from the
// start of the wait or the last change). HashNot: the current snapshot hash
// differs from this value (true immediately if it already does).
// Conditions are checked at once when the wait starts, then on every screen
// change, resize and session end: never by polling.
type WaitParams struct {
	Session   string `json:"session"`
	Text      string `json:"text,omitempty"`
	Regex     string `json:"regex,omitempty"`
	StableMS  int    `json:"stable_ms,omitempty"`
	HashNot   string `json:"hash_not,omitempty"`
	Exited    bool   `json:"exited,omitempty"`
	TimeoutMS int    `json:"timeout_ms,omitempty"` // 0 = DefaultWaitTimeout
}

// WaitResult is the result of session.wait. If the session ends without any
// condition having held (and Exited was not asked for), Matched and TimedOut
// are both false. Snapshot is the screen at return time (pty sessions only;
// nil for exec).
type WaitResult struct {
	Matched   bool      `json:"matched"`
	TimedOut  bool      `json:"timed_out"`
	Condition string    `json:"condition,omitempty"` // "text"|"regex"|"stable"|"hash_not"|"exited"
	Snapshot  *Snapshot `json:"snapshot,omitempty"`
}

// StreamOptions are optional parameters of SubscribeStream.
type StreamOptions struct {
	// Snapshot (pty only): the subscription carries the current screen
	// snapshot and the live stream starts exactly after it, with no gap and
	// no duplicate. The snapshot is returned in StreamSubscription.Snapshot.
	Snapshot bool
}

// ListOptions are the optional parameters of session.list. By default only
// in-memory sessions are listed; All also lists sessions only on disk.
// Limit > 0 caps the result (newest first).
type ListOptions struct {
	All   bool `json:"all,omitempty"`
	Limit int  `json:"limit,omitempty"`
}
