package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/jerrybalmer1/parallel.wire/internal/shim"
)

func runShim(args []string) int {
	if len(args) > 0 {
		fmt.Fprintln(os.Stderr, "usage: wire shim (no arguments)")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := shim.Run(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "wire shim:", err)
		return 1
	}
	return 0
}
