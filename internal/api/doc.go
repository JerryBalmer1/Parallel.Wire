// Package api implements the local JSON-RPC 2.0 control API of the wire
// daemon: newline-delimited JSON over a unix-domain socket (mode 0600).
//
// Methods (params -> result):
//
//	session.create{kind,argv,env?,cwd?,cols?,rows?,id?} -> Info
//	session.list{} -> []Info
//	session.kill{session,sig?} -> {}
//	session.input{session,data(base64)} -> {}
//	session.resize{session,cols,rows} -> {}
//	session.snapshot{session} -> Snapshot
//	session.close_stdin{session} -> {}
//	stream.subscribe{session,stream} -> {subscription}
//	events.subscribe{session,from_seq?,stream?,type?} -> {subscription}
//	unsubscribe{subscription} -> {}
//
// Notifications (server -> client, no id):
//
//	stream.data {subscription,session,stream,data(base64),dropped?}
//	stream.end  {subscription,session,stream}
//	events.event{subscription,event(Envelope)}
//	events.end  {subscription,session}
//
// Error codes: -32700 parse error, -32600 invalid request, -32601 unknown
// method, -32602 invalid params (session.ErrInvalid), -32001 not found
// (session.ErrNotFound), -32000 other.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/jerrybalmer1/parallel.wire/internal/session"
)

// MaxLine is the maximum size of one request line.
const MaxLine = 1 << 20

// JSON-RPC error codes.
const (
	CodeParse          = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeNotFound       = -32001
	CodeServer         = -32000
)

// Notification method names.
const (
	NotifStreamData  = "stream.data"
	NotifStreamEnd   = "stream.end"
	NotifEventsEvent = "events.event"
	NotifEventsEnd   = "events.end"
)

// RPCError is a JSON-RPC error object. It unwraps to session.ErrNotFound /
// session.ErrInvalid for the corresponding codes.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message) }

// Is lets errors.Is(err, session.ErrNotFound) work on client errors.
func (e *RPCError) Is(target error) bool {
	switch target {
	case session.ErrNotFound:
		return e.Code == CodeNotFound
	case session.ErrInvalid:
		return e.Code == CodeInvalidParams
	}
	return false
}

func toRPCError(err error) *RPCError {
	switch {
	case errors.Is(err, session.ErrNotFound):
		return &RPCError{Code: CodeNotFound, Message: err.Error()}
	case errors.Is(err, session.ErrInvalid):
		return &RPCError{Code: CodeInvalidParams, Message: err.Error()}
	}
	var re *RPCError
	if errors.As(err, &re) {
		return re
	}
	return &RPCError{Code: CodeServer, Message: err.Error()}
}

// DefaultSocketPath returns $XDG_RUNTIME_DIR/wire/wire.sock, else
// <user cache dir>/wire/wire.sock (os.TempDir if there is no cache dir).
func DefaultSocketPath() string {
	if d := os.Getenv("XDG_RUNTIME_DIR"); d != "" {
		return filepath.Join(d, "wire", "wire.sock")
	}
	d, err := os.UserCacheDir()
	if err != nil || d == "" {
		d = os.TempDir()
	}
	return filepath.Join(d, "wire", "wire.sock")
}

// Request/response wire types.
type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type sessionParams struct {
	Session string `json:"session"`
}
type killParams struct {
	Session string `json:"session"`
	Sig     string `json:"sig,omitempty"`
}
type inputParams struct {
	Session string `json:"session"`
	Data    []byte `json:"data"`
}
type resizeParams struct {
	Session string `json:"session"`
	Cols    int    `json:"cols"`
	Rows    int    `json:"rows"`
}
type streamSubParams struct {
	Session string `json:"session"`
	Stream  string `json:"stream"`
}
type eventsSubParams struct {
	Session string `json:"session"`
	FromSeq uint64 `json:"from_seq,omitempty"`
	Stream  string `json:"stream,omitempty"`
	Type    string `json:"type,omitempty"`
}
type unsubParams struct {
	Subscription uint64 `json:"subscription"`
}
type subResult struct {
	Subscription uint64 `json:"subscription"`
}
type streamDataParams struct {
	Subscription uint64 `json:"subscription"`
	Session      string `json:"session"`
	Stream       string `json:"stream"`
	Data         []byte `json:"data"`
	Dropped      uint64 `json:"dropped,omitempty"`
}
type streamEndParams struct {
	Subscription uint64 `json:"subscription"`
	Session      string `json:"session"`
	Stream       string `json:"stream"`
}
type eventParams struct {
	Subscription uint64           `json:"subscription"`
	Event        session.Envelope `json:"event"`
}
type eventsEndParams struct {
	Subscription uint64 `json:"subscription"`
	Session      string `json:"session"`
}
