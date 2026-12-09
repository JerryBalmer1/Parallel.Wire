//go:build !windows

package attach

import "os"

// enableVT is a no-op outside Windows.
func enableVT(in, out *os.File) (restore func()) { return func() {} }
