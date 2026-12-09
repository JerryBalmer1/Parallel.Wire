package wire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// This file holds the JSON-RPC 2.0 bits shared by the daemon's API server
// (internal/api) and the Client: method and notification names, error codes,
// RPCError and the request/response/params types. The wire format is
// newline-delimited JSON over a unix-domain socket; see docs/protocol.md.

// MaxLine is the maximum size of one request line (client -> daemon).
const MaxLine = 1 << 20

const (
	clientMaxLine      = 16 << 20 // largest line the client accepts from the daemon
	clientWriteTimeout = 30 * time.Second
	subBuffer          = 1024
	inputChunk         = 256 << 10
)

// JSON-RPC method names (client -> daemon).
const (
	MethodCreate          = "session.create"
	MethodList            = "session.list"
	MethodGet             = "session.get"
	MethodKill            = "session.kill"
	MethodInput           = "session.input"
	MethodResize          = "session.resize"
	MethodSnapshot        = "session.snapshot"
	MethodCloseStdin      = "session.close_stdin"
	MethodStart           = "session.start"
	MethodWait            = "session.wait"
	MethodStreamSubscribe = "stream.subscribe"
	MethodEventsSubscribe = "events.subscribe"
	MethodUnsubscribe     = "unsubscribe"
)

// Notification method names (daemon -> client, no id).
const (
	NotifStreamData  = "stream.data"
	NotifStreamEnd   = "stream.end"
	NotifEventsEvent = "events.event"
	NotifEventsEnd   = "events.end"
)

// JSON-RPC error codes. -32700..-32600 are the standard ones; the -320xx
// range maps the session sentinel errors.
const (
	CodeParse          = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602 // ErrInvalid
	CodeServer         = -32000 // anything else
	CodeNotFound       = -32001 // ErrNotFound
	CodeNotRunning     = -32002 // ErrNotRunning
	CodeLimit          = -32003 // ErrLimit
	CodeClosed         = -32004 // ErrClosed (daemon shutting down)
	CodeNotRecorded    = -32005 // ErrNotRecorded
)

// RPCError is a JSON-RPC error object. errors.Is maps the codes back to the
// package's sentinel errors (ErrNotFound, ErrInvalid, ErrNotRunning,
// ErrLimit, ErrClosed, ErrNotRecorded).
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Error implements the error interface: "rpc error <code>: <message>".
func (e *RPCError) Error() string { return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message) }

// Is implements the errors.Is mapping from RPC codes to sentinel errors.
func (e *RPCError) Is(target error) bool {
	switch target {
	case ErrNotFound:
		return e.Code == CodeNotFound
	case ErrInvalid:
		return e.Code == CodeInvalidParams
	case ErrNotRunning:
		return e.Code == CodeNotRunning
	case ErrLimit:
		return e.Code == CodeLimit
	case ErrClosed:
		return e.Code == CodeClosed
	case ErrNotRecorded:
		return e.Code == CodeNotRecorded
	}
	return false
}

// CodeFor returns the RPC error code for err (CodeServer if it wraps no sentinel).
func CodeFor(err error) int {
	switch {
	case errors.Is(err, ErrNotFound):
		return CodeNotFound
	case errors.Is(err, ErrInvalid):
		return CodeInvalidParams
	case errors.Is(err, ErrNotRunning):
		return CodeNotRunning
	case errors.Is(err, ErrLimit):
		return CodeLimit
	case errors.Is(err, ErrClosed):
		return CodeClosed
	case errors.Is(err, ErrNotRecorded):
		return CodeNotRecorded
	}
	return CodeServer
}

// Request is the JSON-RPC 2.0 request envelope.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response is the JSON-RPC 2.0 response envelope: Result or Error is set.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// Notification is a JSON-RPC 2.0 notification (no ID) pushed by the daemon,
// for example stream.data and events.event.
type Notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Params and results of the individual methods / notifications.
type (
	// SessionParams is the params of the methods that address one session by id.
	SessionParams struct {
		Session string `json:"session"`
	}
	// KillParams is the params of session.kill; Sig optionally names the signal.
	KillParams struct {
		Session string `json:"session"`
		Sig     string `json:"sig,omitempty"`
	}
	// InputParams is the params of session.input; Data is sent to the session's stdin or pty.
	InputParams struct {
		Session string `json:"session"`
		Data    []byte `json:"data"` // base64 on the wire
	}
	// ResizeParams is the params of session.resize (pty sessions).
	ResizeParams struct {
		Session string `json:"session"`
		Cols    int    `json:"cols"`
		Rows    int    `json:"rows"`
	}
	// StreamSubParams is the params of stream.subscribe.
	StreamSubParams struct {
		Session string `json:"session"`
		Stream  string `json:"stream"`
		// Snapshot (pty only): return the current screen snapshot in the result
		// and start the live stream right after it (no gap, no duplicate).
		Snapshot bool `json:"snapshot,omitempty"`
	}
	// EventsSubParams is the params of events.subscribe; FromSeq 0 means live events only.
	EventsSubParams struct {
		Session string `json:"session"`
		FromSeq uint64 `json:"from_seq,omitempty"`
		Stream  string `json:"stream,omitempty"`
		Type    string `json:"type,omitempty"`
	}
	// UnsubParams is the params of unsubscribe.
	UnsubParams struct {
		Subscription uint64 `json:"subscription"`
	}
	// SubResult is the result of stream.subscribe and events.subscribe.
	SubResult struct {
		Subscription uint64    `json:"subscription"`
		Snapshot     *Snapshot `json:"snapshot,omitempty"` // only for stream.subscribe with snapshot:true
	}
	// StreamDataParams is the params of the stream.data notification (a chunk of stream bytes).
	StreamDataParams struct {
		Subscription uint64 `json:"subscription"`
		Session      string `json:"session"`
		Stream       string `json:"stream"`
		Data         []byte `json:"data"`
		Dropped      uint64 `json:"dropped,omitempty"`
	}
	// StreamEndParams is the params of the stream.end notification.
	StreamEndParams struct {
		Subscription uint64 `json:"subscription"`
		Session      string `json:"session"`
		Stream       string `json:"stream"`
	}
	// EventParams is the params of the events.event notification (one event envelope).
	EventParams struct {
		Subscription uint64   `json:"subscription"`
		Event        Envelope `json:"event"`
	}
	// EventsEndParams is the params of the events.end notification.
	EventsEndParams struct {
		Subscription uint64 `json:"subscription"`
		Session      string `json:"session"`
	}
)

// DropEnvelope builds the wire.dropped marker (Seq 0) delivered to a
// subscriber whose backlog overflowed.
func DropEnvelope(sid string, n uint64) Envelope {
	d, _ := json.Marshal(map[string]uint64{"count": n})
	return Envelope{TS: time.Now().UTC(), Session: sid, Origin: OriginDaemon, Type: EvDropped, Data: d}
}

var errLineTooLong = errors.New("wire: line too long")

// readLine reads one newline-terminated line of at most max bytes.
func readLine(r *bufio.Reader, max int) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(buf)+len(chunk) > max+2 {
			return nil, errLineTooLong
		}
		buf = append(buf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			if err == io.EOF && len(bytes.TrimSpace(buf)) > 0 {
				return bytes.TrimRight(buf, "\r\n"), nil
			}
			return nil, err
		}
		buf = bytes.TrimRight(buf, "\r\n")
		if len(buf) > max {
			return nil, errLineTooLong
		}
		return buf, nil
	}
}
