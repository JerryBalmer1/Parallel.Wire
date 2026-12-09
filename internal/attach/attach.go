// Package attach is a minimal terminal client for one pty session.
package attach

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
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

	sub, err := c.SubscribeStream(ctx, sessionID, "pty")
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

	// Initial size + polling resize.
	go func() {
		var lc, lr int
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
