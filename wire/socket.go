package wire

import (
	"os"
	"path/filepath"
)

// DefaultSocketPath returns the daemon's API socket path:
// $XDG_RUNTIME_DIR/wire/wire.sock, else <user cache dir>/wire/wire.sock
// (os.TempDir if there is no cache dir).
//
// On Windows the API is still a unix-domain socket. File modes are not
// enforced there, so the 0600 mode is a no-op: the directory under the user's
// profile (the cache dir) is the access boundary.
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
