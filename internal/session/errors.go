package session

import "errors"

var (
	ErrNotFound   = errors.New("session: not found")
	ErrInvalid    = errors.New("session: invalid argument")
	ErrNotRunning = errors.New("session: not running")
)

// Additional errors (lane B).
var (
	ErrLimit  = errors.New("session: limit reached")
	ErrClosed = errors.New("session: manager closed")
)
