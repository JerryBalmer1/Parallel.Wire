package api

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// Listen creates the socket's parent directory (0700), removes a stale socket
// file (only if nothing answers on it), listens and chmods the socket 0600.
// On Windows the modes are a no-op; instead the parent directory gets a
// protected DACL granting only the current user access, but ONLY when Listen
// created that directory itself in this call; an existing directory's access
// control is left as found. Listen fails if the DACL cannot be applied (see the
// package doc).
func Listen(path string) (net.Listener, error) {
	ln, _, err := ListenDir(path)
	return ln, err
}

// ListenDir is Listen and also reports whether it created the socket's parent
// directory (false: the directory pre-existed and its access control was left
// as found).
func ListenDir(path string) (net.Listener, bool, error) {
	dir := filepath.Dir(path)
	_, statErr := os.Stat(dir)
	// Only a definite "does not exist" counts as ours to create; any other stat
	// failure (permissions, etc.) must never lead to re-ACLing the directory.
	created := errors.Is(statErr, fs.ErrNotExist)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, false, err
	}
	if fi, err := os.Lstat(path); err == nil {
		// Windows may report AF_UNIX socket files as reparse points rather
		// than ModeSocket, so there only plain files and directories are
		// rejected; elsewhere anything but a socket is.
		m := fi.Mode()
		if (runtime.GOOS == "windows" && (m.IsRegular() || m.IsDir())) || (runtime.GOOS != "windows" && m&os.ModeSocket == 0) {
			return nil, created, fmt.Errorf("api: %s exists and is not a socket", path)
		}
		if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
			c.Close()
			return nil, created, fmt.Errorf("api: socket %s already in use (daemon running?)", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, created, err
		}
	}
	// Last, after a stale socket was dealt with: applying the protected DACL
	// strips inherited ACEs from existing children, which would make a stale
	// socket file unreadable.
	// Only a directory Listen created itself: replacing the DACL of an existing
	// directory (say %TEMP%) would rewrite every child's ACL and break other users.
	if created {
		if err := secureDir(dir); err != nil {
			return nil, created, err
		}
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, created, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return nil, created, err
	}
	return ln, created, nil
}
