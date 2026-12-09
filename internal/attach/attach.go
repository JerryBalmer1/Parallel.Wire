// Package attach is a minimal terminal client for one pty session.
package attach

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

// DefaultDetachKey is Ctrl-].
const DefaultDetachKey byte = 0x1d

// Terminal abstracts the controlling terminal so Run can be tested.
type Terminal interface {
	IsTerminal() bool
	// MakeRaw puts the terminal in raw mode and returns a restore function.
	MakeRaw() (restore func() error, err error)
	Size() (cols, rows int, err error)
}

// Options configure Run. Zero values select the process's real terminal.
type Options struct {
	Stdin        io.Reader
	Stdout       io.Writer
	Terminal     Terminal
	DetachKey    byte          // 0 = DefaultDetachKey
	PollInterval time.Duration // resize poll period; 0 = 250ms
}

// ErrNotTerminal is returned when stdin is not a terminal.
var ErrNotTerminal = errors.New("attach: stdin is not a terminal")

// OSTerminal is a Terminal backed by an *os.File (typically os.Stdin).
type OSTerminal struct{ F *os.File }

func (t OSTerminal) fd() int          { return int(t.F.Fd()) }
func (t OSTerminal) IsTerminal() bool { return term.IsTerminal(t.fd()) }

// MakeRaw puts the terminal in raw mode. On Windows it additionally enables
// VT input (on F) and VT output processing (on os.Stdout) so escape sequences
// work in both directions; the returned restore func undoes everything and is
// idempotent.
func (t OSTerminal) MakeRaw() (func() error, error) {
	st, err := term.MakeRaw(t.fd())
	if err != nil {
		return nil, err
	}
	restoreVT := enableVT(t.F, os.Stdout)
	var once sync.Once
	var rerr error
	return func() error {
		once.Do(func() {
			restoreVT()
			rerr = term.Restore(t.fd(), st)
		})
		return rerr
	}, nil
}
func (t OSTerminal) Size() (int, int, error) { return term.GetSize(t.fd()) }

// Run attaches to the pty session until detach (returns nil, session keeps
// running), session exit (prints "[session exited]", returns nil), ctx
// cancellation (returns ctx.Err()) or connection loss (error). The terminal is
// restored on every exit path.
//
// Note: a blocked read on stdin cannot be interrupted portably, so the stdin
// goroutine may outlive Run until the next keypress/EOF.
func Run(ctx context.Context, c *wire.Client, sessionID string, opts Options) error {
	if opts.Stdin == nil {
		opts.Stdin = os.Stdin
	}
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}
	if opts.Terminal == nil {
		opts.Terminal = OSTerminal{F: os.Stdin}
	}
	if opts.DetachKey == 0 {
		opts.DetachKey = DefaultDetachKey
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 250 * time.Millisecond
	}
	tm := opts.Terminal
	if !tm.IsTerminal() {
		return ErrNotTerminal
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Apply the terminal's size first so the snapshot is taken at the right
	// size, then subscribe with a snapshot: the live stream continues exactly
	// after it (no gap, no duplicate).
	var lc, lr int
	if cols, rows, err := tm.Size(); err == nil && cols > 0 && rows > 0 {
		if err := c.Resize(ctx, sessionID, cols, rows); err != nil {
			return err
		}
		lc, lr = cols, rows
	}
	sub, err := c.SubscribeStream(ctx, sessionID, "pty", wire.StreamOptions{Snapshot: true})
	if err != nil {
		return err
	}
	defer sub.Close()

	rawRestore, err := tm.MakeRaw()
	if err != nil {
		return fmt.Errorf("attach: raw mode: %w", err)
	}
	var once sync.Once
	restore := func() { once.Do(func() { _ = rawRestore() }) }
	defer restore()

	errc := make(chan error, 2)
	detach := make(chan struct{}, 1)

	// Polling resize.
	go func() {
		tk := time.NewTicker(opts.PollInterval)
		defer tk.Stop()
		for {
			if cols, rows, err := tm.Size(); err == nil && cols > 0 && rows > 0 && (cols != lc || rows != lr) {
				if err := c.Resize(ctx, sessionID, cols, rows); err != nil {
					if ctx.Err() == nil {
						errc <- err
					}
					return
				}
				lc, lr = cols, rows
			}
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
			}
		}
	}()

	// stdin -> session.input, with detach key handling.
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := opts.Stdin.Read(buf)
			if n > 0 {
				data := buf[:n]
				i := bytes.IndexByte(data, opts.DetachKey)
				if i >= 0 {
					data = data[:i]
				}
				if len(data) > 0 {
					if ierr := c.Input(ctx, sessionID, data); ierr != nil {
						if ctx.Err() == nil {
							errc <- ierr
						}
						return
					}
				}
				if i >= 0 {
					detach <- struct{}{}
					return
				}
			}
			if err != nil {
				return // stdin EOF: keep showing output
			}
		}
	}()

	if rp := Repaint(sub.Snapshot); len(rp) > 0 {
		if _, err := opts.Stdout.Write(rp); err != nil {
			return err
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-detach:
			restore()
			return nil
		case err := <-errc:
			return err
		case it, ok := <-sub.C:
			if !ok {
				select {
				case <-c.Done():
					return wire.ErrConnClosed
				default:
				}
				restore()
				fmt.Fprint(opts.Stdout, "\r\n[session exited]\r\n")
				return nil
			}
			if len(it.Data) > 0 {
				if _, err := opts.Stdout.Write(it.Data); err != nil {
					return err
				}
			}
		}
	}
}

// Repaint renders the escape sequence that redraws a snapshot on a terminal
// of the snapshot's size: clear screen and home (ESC[2J ESC[H), the snapshot's
// rows separated by CRLF (no newline after the last one, so the screen does not
// scroll), then the cursor position ESC[<y+1>;<x+1>H. Control characters in
// the lines are dropped. A nil snapshot yields nil.
func Repaint(s *wire.Snapshot) []byte {
	if s == nil {
		return nil
	}
	n := len(s.Lines)
	if s.Rows > 0 && s.Rows < n {
		n = s.Rows
	}
	var b bytes.Buffer
	b.WriteString("\x1b[2J\x1b[H")
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString(strings.Map(func(r rune) rune {
			if r < 0x20 || (r >= 0x7f && r < 0xa0) {
				return -1
			}
			return r
		}, s.Lines[i]))
	}
	x, y := s.CursorX, s.CursorY
	if x < 0 {
		x = 0
	}
	if y < 0 {
		y = 0
	}
	fmt.Fprintf(&b, "\x1b[%d;%dH", y+1, x+1)
	return b.Bytes()
}
