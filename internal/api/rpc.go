package api

import (
	"errors"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

// DefaultSocketPath is wire.DefaultSocketPath.
func DefaultSocketPath() string { return wire.DefaultSocketPath() }

// toRPCError maps a service error to a JSON-RPC error object.
func toRPCError(err error) *wire.RPCError {
	var re *wire.RPCError
	if errors.As(err, &re) {
		return re
	}
	return &wire.RPCError{Code: wire.CodeFor(err), Message: err.Error()}
}
