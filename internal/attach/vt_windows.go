package attach

import (
	"os"

	"golang.org/x/sys/windows"
)

// enableVT turns on VT input processing on in and VT output processing on out
// (console handles) and returns a function that restores both original modes.
// Handles that are not consoles are left alone. The returned func is safe to
// call more than once.
func enableVT(in, out *os.File) (restore func()) {
	var undo []func()
	set := func(f *os.File, mod func(uint32) uint32) {
		h := windows.Handle(f.Fd())
		var orig uint32
		if windows.GetConsoleMode(h, &orig) != nil {
			return
		}
		if windows.SetConsoleMode(h, mod(orig)) != nil {
			return
		}
		undo = append(undo, func() { _ = windows.SetConsoleMode(h, orig) })
	}
	set(in, vtInputMode)
	set(out, vtOutputMode)
	done := false
	return func() {
		if done {
			return
		}
		done = true
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
	}
}
