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

	"github.com/jerrybalmer1/parallel.wire/wire"
)

func runEvents(args []string) int {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	socket := fs.String("socket", "", "API socket path (default: standard location)")
	from := fs.Uint64("from-seq", 0, "0 = live events only; N >= 1 replays from seq N, then continues live")
	stream := fs.String("stream", "", "only events of this stream")
	typ := fs.String("type", "", "only events of this type")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: wire events [--socket P] [--from-seq N] [--stream S] [--type T] SESSION")
		return 2
	}
	if *socket == "" {
		*socket = wire.DefaultSocketPath()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c, err := wire.Dial(ctx, *socket)
	if err != nil {
		fmt.Fprintf(os.Stderr, "wire events: cannot reach daemon at %s: %v\n", *socket, err)
		return 1
	}
	defer c.Close()
	err = streamEvents(ctx, c, fs.Arg(0), wire.EventFilter{FromSeq: *from, Stream: *stream, Type: *typ}, os.Stdout)
	if err != nil {
		if errors.Is(err, wire.ErrNotRecorded) {
			fmt.Fprintf(os.Stderr, "wire events: cannot replay events of session %s: they were not recorded (session created with events recording off): %v\n", fs.Arg(0), err)
			return 1
		}
		fmt.Fprintln(os.Stderr, "wire events:", err)
		return 1
	}
	return 0
}

// streamEvents writes the session's events to w as NDJSON (one compact JSON
// object per line, one Write per line) until the subscription ends or ctx is
// cancelled (both return nil). A lost connection is an error.
func streamEvents(ctx context.Context, c *wire.Client, sid string, f wire.EventFilter, w io.Writer) error {
	sub, err := c.SubscribeEvents(ctx, sid, f)
	if err != nil {
		return err
	}
	defer sub.Close()
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-sub.C:
			if !ok {
				select {
				case <-c.Done():
					return wire.ErrConnClosed
				default:
				}
				return nil
			}
			b, err := json.Marshal(ev)
			if err != nil {
				return err
			}
			if _, err := w.Write(append(b, '\n')); err != nil {
				return err
			}
		}
	}
}
