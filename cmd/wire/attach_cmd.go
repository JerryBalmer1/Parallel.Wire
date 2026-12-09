package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/api"
	"github.com/jerrybalmer1/parallel.wire/internal/attach"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
)

// parseDetachKey parses "ctrl-X" (X a letter or one of @ [ \ ] ^ _).
func parseDetachKey(s string) (byte, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	rest, ok := strings.CutPrefix(s, "ctrl-")
	if !ok || len(rest) != 1 {
		return 0, fmt.Errorf("invalid detach key %q (want ctrl-<char>, e.g. ctrl-])", s)
	}
	c := rest[0]
	switch {
	case c >= 'a' && c <= 'z':
		return c - 'a' + 1, nil
	case c == '@':
		return 0, fmt.Errorf("ctrl-@ (NUL) cannot be used as detach key")
	case c >= '[' && c <= '_':
		return c - '@', nil
	}
	return 0, fmt.Errorf("invalid detach key %q", s)
}

func runAttach(args []string) int {
	fs := flag.NewFlagSet("attach", flag.ContinueOnError)
	socket := fs.String("socket", "", "API socket path (default: standard location)")
	dk := fs.String("detach-key", "ctrl-]", "detach key, ctrl-<char>")
	newSess := fs.Bool("new", false, "create a new pty session running the command after --")
	list := fs.Bool("list", false, "list sessions and exit")
	cols := fs.Int("cols", 0, "terminal columns for --new (default: current size or 80)")
	rows := fs.Int("rows", 0, "terminal rows for --new (default: current size or 24)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	key, err := parseDetachKey(*dk)
	if err != nil {
		fmt.Fprintln(os.Stderr, "wire attach:", err)
		return 2
	}
	rest := fs.Args()
	switch {
	case *list && (*newSess || len(rest) > 0):
		fmt.Fprintln(os.Stderr, "wire attach: --list takes no other arguments")
		return 2
	case *newSess && len(rest) == 0:
		fmt.Fprintln(os.Stderr, "wire attach: --new requires a command after --")
		return 2
	case !*list && !*newSess && len(rest) != 1:
		fmt.Fprintln(os.Stderr, "usage: wire attach [flags] ( SESSION_ID | --new -- CMD ARGS... | --list )")
		return 2
	}
	if *socket == "" {
		*socket = api.DefaultSocketPath()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c, err := api.Dial(ctx, *socket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "wire attach: cannot reach daemon at %s: %v\n", *socket, err)
		return 1
	}
	defer c.Close()

	if *list {
		infos, err := c.List(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, "wire attach:", err)
			return 1
		}
		printTable(infos)
		return 0
	}

	term := attach.OSTerminal{F: os.Stdin}
	if !term.IsTerminal() {
		fmt.Fprintln(os.Stderr, "wire attach: stdin is not a terminal (attach needs an interactive terminal)")
		return 1
	}
	id := ""
	if *newSess {
		cw, rw := *cols, *rows
		if tc, tr, err := term.Size(); err == nil {
			if cw <= 0 {
				cw = tc
			}
			if rw <= 0 {
				rw = tr
			}
		}
		if cw <= 0 {
			cw = 80
		}
		if rw <= 0 {
			rw = 24
		}
		var env []string
		if t := os.Getenv("TERM"); t != "" {
			env = append(env, "TERM="+t)
		}
		info, err := c.Create(ctx, session.CreateParams{Kind: "pty", Argv: rest, Env: env, Cols: cw, Rows: rw})
		if err != nil {
			fmt.Fprintln(os.Stderr, "wire attach:", err)
			return 1
		}
		id = info.ID
	} else {
		id = rest[0]
	}
	err = attach.Run(ctx, c, id, attach.Options{Terminal: term, DetachKey: key})
	if err != nil {
		fmt.Fprintln(os.Stderr, "wire attach:", err)
		return 1
	}
	// Run returns nil on detach or session exit; report only if still running.
	lctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if infos, err := c.List(lctx); err == nil {
		for _, in := range infos {
			if in.ID == id && in.State == session.StateRunning {
				fmt.Printf("[detached] session %s is still running; re-attach with: wire attach %s\n", id, id)
			}
		}
	}
	return 0
}

func printTable(infos []session.Info) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tKIND\tSTATE\tTRANSPORT\tSTARTED\tCOMMAND")
	for _, in := range infos {
		st := in.State
		if in.ExitCode != nil {
			st = fmt.Sprintf("%s(%d)", st, *in.ExitCode)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", in.ID, in.Kind, st, in.Transport,
			in.Started.Local().Format("2006-01-02 15:04:05"), strings.Join(in.Argv, " "))
	}
	tw.Flush()
}
