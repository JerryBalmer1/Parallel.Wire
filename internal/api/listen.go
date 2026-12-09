package api

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// Listen creates the socket's parent directory (0700), removes a stale socket
// file (only if nothing answers on it), listens and chmods the socket 0600.
// On Windows the modes are a no-op (see the package doc).
func Listen(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if fi, err := os.Lstat(path); err == nil {
		// Windows may report AF_UNIX socket files as reparse points rather
		// than ModeSocket, so there only plain files and directories are
		// rejected; elsewhere anything but a socket is.
		m := fi.Mode()
		if (runtime.GOOS == "windows" && (m.IsRegular() || m.IsDir())) || (runtime.GOOS != "windows" && m&os.ModeSocket == 0) {
			return nil, fmt.Errorf("api: %s exists and is not a socket", path)
		}
		if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
			c.Close()
			return nil, fmt.Errorf("api: socket %s already in use (daemon running?)", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}
