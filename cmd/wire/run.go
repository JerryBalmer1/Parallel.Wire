package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/attach"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

const runUsage = "usage: wire run [--socket P] [--pty [--cols N --rows N]] [--id ID] [--record-output=BOOL] [--record-input=BOOL] [--record-events=BOOL] -- CMD ARGS..."

// drainTimeout bounds how long run waits for the output streams to end after
// the session ended.
const drainTimeout = 10 * time.Second

// runOptions is the parsed configuration of one `wire run`.
type runOptions struct {
	pty        bool
	cols, rows int
	id         string
	argv       []string
	env        []string
	record     *wire.RecordOptions // nil: daemon defaults

	stdin    io.Reader
	stdinTTY bool
	stdout   io.Writer
	stderr   io.Writer
	// rawTerm, if non-nil, is used to put a terminal stdin in raw mode (pty only).
	rawTerm attach.Terminal
}

func runRun(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	socket := fs.String("socket", "", "API socket path (default: standard location)")
	pty := fs.Bool("pty", false, "run in a pty session (default: exec with separate stdout/stderr)")
	cols := fs.Int("cols", 0, "pty columns (default: current terminal size or 80)")
	rows := fs.Int("rows", 0, "pty rows (default: current terminal size or 24)")
	id := fs.String("id", "", "session id (default: generated)")
	recOut := fs.Bool("record-output", true, "record this session's output (default: the daemon's setting)")
	recIn := fs.Bool("record-input", false, "record this session's input (default: the daemon's setting)")
	recEv := fs.Bool("record-events", true, "record this session's events (default: the daemon's setting)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	argv := fs.Args()
	if len(argv) == 0 {
		fmt.Fprintln(os.Stderr, runUsage)
		return 2
	}
	if !*pty && (*cols != 0 || *rows != 0) {
		fmt.Fprintln(os.Stderr, "wire run: --cols/--rows require --pty")
		return 2
	}
	if *cols < 0 || *rows < 0 {
		fmt.Fprintln(os.Stderr, "wire run: --cols/--rows must be positive")
		return 2
	}
	record := recordFromFlags(fs, *recOut, *recIn, *recEv)
	if *socket == "" {
		*socket = wire.DefaultSocketPath()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c, err := wire.Dial(ctx, *socket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "wire run: cannot reach daemon at %s: %v\n", *socket, err)
		return 1
	}
	defer c.Close()

	o := runOptions{pty: *pty, cols: *cols, rows: *rows, id: *id, argv: argv, record: record,
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr}
	stdinTerm := attach.OSTerminal{F: os.Stdin}
	o.stdinTTY = stdinTerm.IsTerminal()
	if o.pty {
		if o.cols == 0 || o.rows == 0 {
			tc, tr := terminalSize()
			if o.cols == 0 {
				o.cols = tc
			}
			if o.rows == 0 {
				o.rows = tr
			}
		}
		if t := os.Getenv("TERM"); t != "" {
			o.env = append(o.env, "TERM="+t)
		}
		if o.stdinTTY {
			o.rawTerm = stdinTerm
		}
	}
	return execRun(ctx, c, o)
}

// recordFromFlags builds CreateParams.Record from the record flags that were
// given explicitly on the command line (flag.Visit); nil if none was.
func recordFromFlags(fs *flag.FlagSet, out, in, ev bool) *wire.RecordOptions {
	var r *wire.RecordOptions
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "record-output":
			r = orNew(r)
			r.Output = wire.Bool(out)
		case "record-input":
			r = orNew(r)
			r.Input = wire.Bool(in)
		case "record-events":
			r = orNew(r)
			r.Events = wire.Bool(ev)
		}
	})
	return r
}

func orNew(r *wire.RecordOptions) *wire.RecordOptions {
	if r == nil {
		return &wire.RecordOptions{}
	}
	return r
}

// terminalSize is the size of stdout's (else stdin's) terminal, 80x24 if none.
func terminalSize() (int, int) {
	for _, f := range []*os.File{os.Stdout, os.Stdin} {
		if cols, rows, err := (attach.OSTerminal{F: f}).Size(); err == nil && cols > 0 && rows > 0 {
			return cols, rows
		}
	}
	return 80, 24
}

// execRun creates the session, relays its output and input, waits for the end
// and returns the process exit code: the child's exit code; 1 if the child
// died by a signal or the daemon killed the session; 130 if ctx was cancelled
// (the session keeps running).
func execRun(ctx context.Context, c *wire.Client, o runOptions) int {
	fail := func(format string, a ...any) int {
		fmt.Fprintf(o.stderr, "wire run: "+format+"\n", a...)
		return 1
	}
	p := wire.CreateParams{ID: o.id, Kind: wire.KindExec, Argv: o.argv, Env: o.env, Paused: true, Record: o.record}
	if o.pty {
		p.Kind, p.Cols, p.Rows = wire.KindPTY, o.cols, o.rows
	}
	info, err := c.Create(ctx, p)
	if err != nil {
		if ctx.Err() != nil {
			return 130
		}
		return fail("%v", err)
	}
	sid := info.ID
	fmt.Fprintf(o.stderr, "wire: session %s\n", sid)

	// The session was created Paused: its streams are held back until we call
	// Start below, after every subscription is in place, so no output is lost.
	var evSub *wire.EventSubscription
	var outs []*pump
	cleanup := func() {
		if evSub != nil {
			evSub.Close()
		}
		for _, p := range outs {
			p.sub.Close()
		}
	}
	defer cleanup()

	// Events replay from seq 1, so the end of the session cannot be missed.
	evSub, err = c.SubscribeEvents(ctx, sid, wire.EventFilter{FromSeq: 1})
	if err != nil {
		return fail("events: %v", err)
	}
	streams := []struct {
		name string
		w    io.Writer
	}{{wire.StreamStdout, o.stdout}, {wire.StreamStderr, o.stderr}}
	if o.pty {
		streams = []struct {
			name string
			w    io.Writer
		}{{wire.StreamPTY, o.stdout}}
	}
	for _, s := range streams {
		sub, err := c.SubscribeStream(ctx, sid, s.name)
		if err != nil {
			return fail("%s stream: %v", s.name, err)
		}
		pm := &pump{sub: sub, w: s.w, errw: o.stderr, done: make(chan struct{})}
		outs = append(outs, pm)
		go pm.run()
	}

	if err := c.Start(ctx, sid); err != nil {
		return fail("start: %v", err)
	}

	if o.stdin != nil {
		restore := func() {}
		if o.pty && o.stdinTTY && o.rawTerm != nil {
			if r, err := o.rawTerm.MakeRaw(); err == nil {
				var once sync.Once
				restore = func() { once.Do(func() { _ = r() }) }
			}
		}
		defer restore()
		go forwardStdin(ctx, c, sid, o.stdin, !o.pty)
	}

	// Wait for the terminal event.
	code, msg := waitEnd(ctx, c, evSub, sid)
	if ctx.Err() != nil {
		return 130
	}
	// Drain the output streams (they end after the session ends).
	deadline := time.After(drainTimeout)
	for _, p := range outs {
		select {
		case <-p.done:
		case <-deadline:
			fmt.Fprintln(o.stderr, "wire run: timed out waiting for output streams to end")
			deadline = nil
		case <-ctx.Done():
			return 130
		}
	}
	if msg != "" {
		fmt.Fprintf(o.stderr, "wire: session %s %s\n", sid, msg)
	}
	return code
}

// pump copies a stream subscription to w until the channel closes.
type pump struct {
	sub  *wire.StreamSubscription
	w    io.Writer
	errw io.Writer
	done chan struct{}
}

func (p *pump) run() {
	defer close(p.done)
	for it := range p.sub.C {
		if len(it.Data) > 0 {
			if _, err := p.w.Write(it.Data); err != nil {
				// Keep consuming so the subscription does not back up.
				for range p.sub.C {
				}
				return
			}
		}
		if it.Dropped > 0 {
			fmt.Fprintf(p.errw, "wire: %d output chunks dropped (slow consumer)\n", it.Dropped)
		}
	}
}

// waitEnd waits for session.exited / session.killed and maps it to an exit
// code and a message for stderr.
func waitEnd(ctx context.Context, c *wire.Client, sub *wire.EventSubscription, sid string) (int, string) {
	for {
		select {
		case <-ctx.Done():
			return 130, ""
		case ev, ok := <-sub.C:
			if !ok {
				return endFromGet(ctx, c, sid)
			}
			switch ev.Type {
			case wire.EvSessionExited:
				var d struct {
					Code   int    `json:"code"`
					Signal string `json:"signal"`
				}
				_ = json.Unmarshal(ev.Data, &d)
				return exitMapping(d.Code, d.Signal)
			case wire.EvSessionKilled:
				var d struct {
					Reason string `json:"reason"`
					Detail string `json:"detail"`
				}
				_ = json.Unmarshal(ev.Data, &d)
				m := "killed by the daemon: " + d.Reason
				if d.Detail != "" {
					m += " (" + d.Detail + ")"
				}
				return 1, m
			}
		}
	}
}

// endFromGet is the fallback when the event stream ended without a terminal event.
func endFromGet(ctx context.Context, c *wire.Client, sid string) (int, string) {
	gctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	info, err := c.Get(gctx, sid)
	if err != nil {
		return 1, "ended, but its state is unknown: " + err.Error()
	}
	switch info.State {
	case wire.StateExited:
		code := -1
		if info.ExitCode != nil {
			code = *info.ExitCode
		}
		return exitMapping(code, info.Signal)
	case wire.StateKilled:
		return 1, "killed by the daemon"
	}
	return 1, "event stream ended while the session is " + info.State
}

// exitMapping maps a child's exit report to the exit code of wire run.
func exitMapping(code int, signal string) (int, string) {
	if signal != "" {
		return 1, "killed by signal " + strings.TrimPrefix(signal, "SIG")
	}
	if code < 0 || code > 255 {
		return 1, fmt.Sprintf("exited with unusable code %d", code)
	}
	return code, ""
}

// forwardStdin copies r to the session in chunks; at EOF it closes the
// child's stdin when closeAtEOF (exec sessions). Errors end forwarding
// silently: the session may simply have ended.
func forwardStdin(ctx context.Context, c *wire.Client, sid string, r io.Reader, closeAtEOF bool) {
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if ierr := c.Input(ctx, sid, buf[:n]); ierr != nil {
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && closeAtEOF {
				_ = c.CloseStdin(ctx, sid)
			}
			return
		}
	}
}
