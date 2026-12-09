package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/jerrybalmer1/parallel.wire/wire"
)

const waitUsage = "usage: wire wait [--socket P] [--text T] [--regex R] [--stable-ms N] [--hash-not H] [--exited] [--timeout-ms N] [--json] SESSION_ID"

// Exit codes of wire wait besides 0 (matched), 1 (error / session ended
// without a match) and 2 (usage).
const exitWaitTimeout = 124

func runWait(args []string) int {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "%s\n\nBlocks until a condition holds (the first one wins). Text, regex, stable-ms and\nhash-not need a pty session; exited works for any session.\n\nexit codes: 0 matched, 124 timed out, 1 session ended without a match or any\nother error, 2 usage error.\n\nflags:\n", waitUsage)
		fs.PrintDefaults()
	}
	socket := fs.String("socket", "", "API socket path (default: standard location)")
	text := fs.String("text", "", "wait until the screen text contains this substring")
	regex := fs.String("regex", "", "wait until the screen text matches this RE2 regular expression")
	stable := fs.Int("stable-ms", 0, "wait until the screen has not changed for N ms")
	hashNot := fs.String("hash-not", "", "wait until the screen hash differs from H (see the hash of a snapshot)")
	exited := fs.Bool("exited", false, "wait until the session has exited")
	timeout := fs.Int("timeout-ms", 0, "give up after N ms (default 30000, maximum 600000)")
	asJSON := fs.Bool("json", false, "print the result as one line of JSON instead of the screen lines")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, waitUsage)
		return 2
	}
	p := wire.WaitParams{Session: fs.Arg(0), Text: *text, Regex: *regex, StableMS: *stable, HashNot: *hashNot, Exited: *exited, TimeoutMS: *timeout}
	if p.Text == "" && p.Regex == "" && p.StableMS <= 0 && p.HashNot == "" && !p.Exited {
		fmt.Fprintln(os.Stderr, "wire wait: give at least one condition (--text, --regex, --stable-ms, --hash-not, --exited)")
		fmt.Fprintln(os.Stderr, waitUsage)
		return 2
	}
	if p.StableMS < 0 || p.TimeoutMS < 0 {
		fmt.Fprintln(os.Stderr, "wire wait: --stable-ms and --timeout-ms must not be negative")
		return 2
	}
	if *socket == "" {
		*socket = wire.DefaultSocketPath()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c, err := wire.Dial(ctx, *socket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "wire wait: cannot reach daemon at %s: %v\n", *socket, err)
		return 1
	}
	defer c.Close()
	return execWait(ctx, c, p, *asJSON, os.Stdout, os.Stderr)
}

// execWait performs the wait and maps the result to the exit code: 0 matched,
// 124 timed out, 1 the session ended without a match or an error.
func execWait(ctx context.Context, c *wire.Client, p wire.WaitParams, asJSON bool, stdout, stderr io.Writer) int {
	res, err := c.Wait(ctx, p)
	if err != nil {
		if ctx.Err() != nil {
			return 130
		}
		fmt.Fprintf(stderr, "wire wait: %v\n", err)
		return 1
	}
	if asJSON {
		b, err := json.Marshal(res)
		if err != nil {
			fmt.Fprintf(stderr, "wire wait: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "%s\n", b)
	} else if res.Snapshot != nil {
		for _, l := range res.Snapshot.Lines {
			fmt.Fprintf(stdout, "%s\n", l)
		}
	}
	switch {
	case res.Matched:
		return 0
	case res.TimedOut:
		fmt.Fprintf(stderr, "wire wait: timed out\n")
		return exitWaitTimeout
	}
	fmt.Fprintf(stderr, "wire wait: session %s ended without a match\n", p.Session)
	return 1
}
