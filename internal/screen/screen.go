// Package screen maintains a text model of a terminal screen fed with raw pty
// output, so a pty session can be snapshotted as plain text.
//
// Backend choice: tuios.dev/vt (v0.3.3), whose default build is pure Go and
// builds with CGO_ENABLED=0 (the libghostty backend is behind the "ghostty"
// build tag and is not used). It passed the snapshot tests in this package, so
// charm.land/cvt was not needed. hinshun/vt10x is deliberately not used.
package screen

import (
	"strings"
	"sync"

	"tuios.dev/vt"
)

// Snapshot is a text rendering of the screen.
type Snapshot struct {
	Cols, Rows       int
	CursorX, CursorY int
	Lines            []string // Rows lines, trailing spaces trimmed
}

// Screen is a terminal screen model. All methods are safe for concurrent use.
type Screen interface {
	Write(p []byte) (int, error)
	Resize(cols, rows int)
	Snapshot() Snapshot
}

type emu struct {
	mu sync.Mutex
	t  vt.Terminal
}

// New returns a Screen of the given size (clamped to at least 1x1).
func New(cols, rows int) Screen {
	if cols < 1 {
		cols = 1
	}
	if rows < 1 {
		rows = 1
	}
	return &emu{t: vt.New(cols, rows)}
}

func (e *emu) Write(p []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, err := e.t.Write(p)
	// Discard the emulator's replies to terminal queries; nobody reads them.
	e.t.TakeResponses()
	return n, err
}

func (e *emu) Resize(cols, rows int) {
	if cols < 1 || rows < 1 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.t.Resize(cols, rows)
}

func (e *emu) Snapshot() Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	w, h := e.t.Width(), e.t.Height()
	s := Snapshot{Cols: w, Rows: h, Lines: make([]string, h)}
	pos := e.t.CursorPosition()
	s.CursorX, s.CursorY = pos.X, pos.Y
	var b strings.Builder
	for y := 0; y < h; y++ {
		b.Reset()
		for x := 0; x < w; x++ {
			c := e.t.CellAt(x, y)
			switch {
			case c == nil:
				b.WriteByte(' ')
			case c.Width == 0:
				// continuation of a wide cell
			case c.Content == "":
				b.WriteByte(' ')
			default:
				b.WriteString(c.Content)
			}
		}
		s.Lines[y] = strings.TrimRight(b.String(), " ")
	}
	return s
}

// Close releases emulator resources. Optional; the Screen is unusable after.
func (e *emu) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.t.Close()
}
