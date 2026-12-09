// Package proto is the frozen wire protocol between the wire daemon (host,
// yamux client) and the wire shim (remote, yamux server).
//
// The shim is treated as hostile: every decoder here is strict, bounded and
// returns an error rather than panicking. Callers must treat any error from
// this package, when reading from the peer, as a protocol violation.
package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
)

// Version is the protocol version exchanged in hello. A mismatch is fatal.
const Version = 1

// Limits. These are part of the protocol.
const (
	MaxFrameSize   = 64 * 1024 // max JSON payload of a control/header frame
	MaxEventLine   = 64 * 1024 // max length of one event line from a child
	MaxArgv        = 1024
	MaxEnv         = 4096
	MaxStringBytes = 32 * 1024 // any single argv/env/cwd string
	MaxDim         = 10000     // cols/rows upper bound
	// MaxStreamsPerSession is the number of yamux streams one session may use.
	MaxStreamsPerSession = 4
	// MaxConnStreams is the cap on concurrently open yamux streams per
	// connection (control + sessions*streams); the daemon enforces it.
	MaxConnStreams = 1024
)

// Session kinds.
const (
	KindExec = "exec"
	KindPTY  = "pty"
)

// Stream names carried in stream headers.
const (
	StreamPTY    = "pty"    // bidirectional raw bytes (pty sessions)
	StreamStdin  = "stdin"  // daemon -> shim
	StreamStdout = "stdout" // shim -> daemon
	StreamStderr = "stderr" // shim -> daemon
	StreamEvents = "events" // shim -> daemon, newline-delimited JSON
)

// Message type tags.
const (
	TypeHello      = "hello"
	TypeSpawn      = "spawn"
	TypeSpawned    = "spawned"
	TypeOpen       = "open"
	TypeResize     = "resize"
	TypeSignal     = "signal"
	TypeCloseStdin = "close_stdin"
	TypeExited     = "exited"
	TypeError      = "error"
)

var (
	ErrFrameTooLarge = errors.New("proto: frame exceeds maximum size")
	ErrEmptyFrame    = errors.New("proto: empty frame")
	ErrUnknownType   = errors.New("proto: unknown message type")
	ErrInvalid       = errors.New("proto: invalid message")
	ErrVersion       = errors.New("proto: version mismatch")
)

var idRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// NameRe matches valid event stream names (free-form named streams).
var NameRe = regexp.MustCompile(`^[a-z0-9._-]{1,64}$`)

// ValidID reports whether s is a legal session id.
func ValidID(s string) bool { return idRe.MatchString(s) }

// ValidStreamName reports whether s is a legal named event stream.
func ValidStreamName(s string) bool { return NameRe.MatchString(s) }

// ---- Framing ---------------------------------------------------------------

// WriteFrame writes a 4-byte big-endian length followed by payload.
func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) == 0 {
		return ErrEmptyFrame
	}
	if len(payload) > MaxFrameSize {
		return ErrFrameTooLarge
	}
	buf := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(buf, uint32(len(payload)))
	copy(buf[4:], payload)
	_, err := w.Write(buf) // single Write keeps frames atomic per writer
	return err
}

// ReadFrame reads one frame. An oversize length is rejected before any body
// byte is read or allocated.
func ReadFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrEmptyFrame
	}
	if n > MaxFrameSize {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, MaxFrameSize)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return body, nil
}

// ---- Messages --------------------------------------------------------------

// Hello is the first message in both directions on the control stream.
type Hello struct {
	Type         string `json:"type"`
	ProtoVersion int    `json:"proto_version"`
}

// Spawn (daemon -> shim) starts a session.
type Spawn struct {
	Type string   `json:"type"`
	ID   string   `json:"id"`
	Kind string   `json:"kind"`
	Argv []string `json:"argv"`
	Env  []string `json:"env,omitempty"` // KEY=VALUE, appended to shim env
	Cwd  string   `json:"cwd,omitempty"`
	Cols int      `json:"cols,omitempty"` // pty only
	Rows int      `json:"rows,omitempty"` // pty only
}

// Spawned (shim -> daemon) acknowledges Spawn: the child is started and the
// shim is waiting for the daemon to open the session's streams.
type Spawned struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// Open (daemon -> shim) announces that a stream for session ID is about to be
// opened. The stream header frame is authoritative; Open lets the shim
// pre-validate.
type Open struct {
	Type   string `json:"type"`
	ID     string `json:"id"`
	Stream string `json:"stream"`
}

// Resize (daemon -> shim) changes pty window size.
type Resize struct {
	Type string `json:"type"`
	ID   string `json:"id"`
	Cols int    `json:"cols"`
	Rows int    `json:"rows"`
}

// Signal (daemon -> shim) delivers a signal to the session's child
// (process group). Sig is a name without "SIG": INT TERM KILL HUP QUIT USR1 USR2.
type Signal struct {
	Type string `json:"type"`
	ID   string `json:"id"`
	Sig  string `json:"sig"`
}

// CloseStdin (daemon -> shim) closes the child's stdin (exec sessions).
type CloseStdin struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// Exited (shim -> daemon) is sent after the child exited AND the shim has
// finished and closed all output streams. Code is the exit status (or -1 when
// killed by a signal, in which case Signal is set).
type Exited struct {
	Type   string `json:"type"`
	ID     string `json:"id"`
	Code   int    `json:"code"`
	Signal string `json:"signal,omitempty"`
}

// Error (shim -> daemon) reports a failure for a session (e.g. spawn failed).
// ID may be empty for connection-level errors. Message is a claim; display only.
type Error struct {
	Type    string `json:"type"`
	ID      string `json:"id,omitempty"`
	Message string `json:"message"`
}

// StreamHeader is the first frame on every non-control yamux stream, written
// by the daemon. Everything after it is raw bytes.
type StreamHeader struct {
	ID     string `json:"id"`
	Stream string `json:"stream"`
}

var validSignals = map[string]bool{
	"INT": true, "TERM": true, "KILL": true, "HUP": true, "QUIT": true, "USR1": true, "USR2": true,
}

// ValidSignal reports whether name is an allowed signal name.
func ValidSignal(name string) bool { return validSignals[name] }

func validStreamForKind(kind, stream string) bool {
	switch kind {
	case KindPTY:
		return stream == StreamPTY || stream == StreamEvents
	case KindExec:
		return stream == StreamStdin || stream == StreamStdout || stream == StreamStderr || stream == StreamEvents
	}
	return false
}

// StreamsFor returns the streams the daemon opens for a session kind.
func StreamsFor(kind string) []string {
	switch kind {
	case KindPTY:
		return []string{StreamPTY, StreamEvents}
	case KindExec:
		return []string{StreamStdin, StreamStdout, StreamStderr, StreamEvents}
	}
	return nil
}

// ValidStream reports whether stream is legal for kind.
func ValidStream(kind, stream string) bool { return validStreamForKind(kind, stream) }

func validDim(n int) bool { return n >= 1 && n <= MaxDim }

func bad(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

func (m *Hello) validate() error {
	if m.ProtoVersion != Version {
		return fmt.Errorf("%w: peer %d, ours %d", ErrVersion, m.ProtoVersion, Version)
	}
	return nil
}

func (m *Spawn) validate() error {
	if !ValidID(m.ID) {
		return bad("spawn id")
	}
	if m.Kind != KindExec && m.Kind != KindPTY {
		return bad("spawn kind %q", m.Kind)
	}
	if len(m.Argv) < 1 || len(m.Argv) > MaxArgv {
		return bad("spawn argv count")
	}
	if len(m.Env) > MaxEnv {
		return bad("spawn env count")
	}
	for _, s := range m.Argv {
		if len(s) > MaxStringBytes {
			return bad("spawn argv string too long")
		}
	}
	for _, s := range m.Env {
		if len(s) > MaxStringBytes {
			return bad("spawn env string too long")
		}
	}
	if len(m.Cwd) > MaxStringBytes {
		return bad("spawn cwd too long")
	}
	if m.Kind == KindPTY && (!validDim(m.Cols) || !validDim(m.Rows)) {
		return bad("spawn pty size")
	}
	if m.Kind == KindExec && (m.Cols != 0 || m.Rows != 0) {
		return bad("spawn exec with size")
	}
	return nil
}

func (m *Spawned) validate() error {
	if !ValidID(m.ID) {
		return bad("spawned id")
	}
	return nil
}

func (m *Open) validate() error {
	if !ValidID(m.ID) {
		return bad("open id")
	}
	switch m.Stream {
	case StreamPTY, StreamStdin, StreamStdout, StreamStderr, StreamEvents:
		return nil
	}
	return bad("open stream %q", m.Stream)
}

func (m *Resize) validate() error {
	if !ValidID(m.ID) || !validDim(m.Cols) || !validDim(m.Rows) {
		return bad("resize")
	}
	return nil
}

func (m *Signal) validate() error {
	if !ValidID(m.ID) || !ValidSignal(m.Sig) {
		return bad("signal")
	}
	return nil
}

func (m *CloseStdin) validate() error {
	if !ValidID(m.ID) {
		return bad("close_stdin id")
	}
	return nil
}

func (m *Exited) validate() error {
	if !ValidID(m.ID) {
		return bad("exited id")
	}
	if len(m.Signal) > 16 {
		return bad("exited signal")
	}
	return nil
}

func (m *Error) validate() error {
	if m.ID != "" && !ValidID(m.ID) {
		return bad("error id")
	}
	if len(m.Message) > 4096 {
		m.Message = m.Message[:4096]
	}
	return nil
}

func (h *StreamHeader) Validate() error {
	if !ValidID(h.ID) {
		return bad("header id")
	}
	switch h.Stream {
	case StreamPTY, StreamStdin, StreamStdout, StreamStderr, StreamEvents:
		return nil
	}
	return bad("header stream %q", h.Stream)
}

// ---- Encode / Decode --------------------------------------------------------

// Marshal encodes a message (a pointer to one of the message structs),
// setting its Type tag, and validates it.
func Marshal(msg any) ([]byte, error) {
	var tag string
	var v interface{ validate() error }
	switch m := msg.(type) {
	case *Hello:
		m.Type, tag, v = TypeHello, TypeHello, m
	case *Spawn:
		m.Type, tag, v = TypeSpawn, TypeSpawn, m
	case *Spawned:
		m.Type, tag, v = TypeSpawned, TypeSpawned, m
	case *Open:
		m.Type, tag, v = TypeOpen, TypeOpen, m
	case *Resize:
		m.Type, tag, v = TypeResize, TypeResize, m
	case *Signal:
		m.Type, tag, v = TypeSignal, TypeSignal, m
	case *CloseStdin:
		m.Type, tag, v = TypeCloseStdin, TypeCloseStdin, m
	case *Exited:
		m.Type, tag, v = TypeExited, TypeExited, m
	case *Error:
		m.Type, tag, v = TypeError, TypeError, m
	default:
		return nil, fmt.Errorf("%w: cannot marshal %T", ErrInvalid, msg)
	}
	_ = tag
	if err := v.validate(); err != nil {
		return nil, err
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxFrameSize {
		return nil, ErrFrameTooLarge
	}
	return b, nil
}

// Unmarshal strictly decodes one control message payload and validates it.
// It returns a pointer to the concrete message struct. Unknown fields,
// trailing data and unknown types are errors.
func Unmarshal(payload []byte) (any, error) {
	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &probe); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var (
		msg any
		v   interface{ validate() error }
	)
	switch probe.Type {
	case TypeHello:
		m := &Hello{}
		msg, v = m, m
	case TypeSpawn:
		m := &Spawn{}
		msg, v = m, m
	case TypeSpawned:
		m := &Spawned{}
		msg, v = m, m
	case TypeOpen:
		m := &Open{}
		msg, v = m, m
	case TypeResize:
		m := &Resize{}
		msg, v = m, m
	case TypeSignal:
		m := &Signal{}
		msg, v = m, m
	case TypeCloseStdin:
		m := &CloseStdin{}
		msg, v = m, m
	case TypeExited:
		m := &Exited{}
		msg, v = m, m
	case TypeError:
		m := &Error{}
		msg, v = m, m
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownType, probe.Type)
	}
	if err := strictDecode(payload, msg); err != nil {
		return nil, err
	}
	if err := v.validate(); err != nil {
		return nil, err
	}
	return msg, nil
}

func strictDecode(payload []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if dec.More() {
		return bad("trailing data")
	}
	return nil
}

// WriteMsg marshals and frames msg onto w.
func WriteMsg(w io.Writer, msg any) error {
	b, err := Marshal(msg)
	if err != nil {
		return err
	}
	return WriteFrame(w, b)
}

// ReadMsg reads and decodes one control message.
func ReadMsg(r io.Reader) (any, error) {
	b, err := ReadFrame(r)
	if err != nil {
		return nil, err
	}
	return Unmarshal(b)
}

// WriteHeader frames a stream header onto w.
func WriteHeader(w io.Writer, h StreamHeader) error {
	if err := h.Validate(); err != nil {
		return err
	}
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	return WriteFrame(w, b)
}

// ReadHeader reads and validates a stream header.
func ReadHeader(r io.Reader) (StreamHeader, error) {
	var h StreamHeader
	b, err := ReadFrame(r)
	if err != nil {
		return h, err
	}
	if err := strictDecode(b, &h); err != nil {
		return h, err
	}
	return h, h.Validate()
}
