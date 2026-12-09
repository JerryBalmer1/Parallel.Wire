package session

import "github.com/jerrybalmer1/parallel.wire/wire"

// Sentinel errors are the public ones, so errors.Is works across packages.
var (
	ErrNotFound    = wire.ErrNotFound
	ErrInvalid     = wire.ErrInvalid
	ErrNotRunning  = wire.ErrNotRunning
	ErrLimit       = wire.ErrLimit
	ErrClosed      = wire.ErrClosed
	ErrNotRecorded = wire.ErrNotRecorded
)
