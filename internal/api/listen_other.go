//go:build !windows

package api

// secureDir is a no-op off Windows: Listen creates the directory 0700 and the
// socket 0600, and the file modes are the access boundary.
func secureDir(dir string) error { return nil }
