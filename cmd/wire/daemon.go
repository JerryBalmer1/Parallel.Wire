package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/jerrybalmer1/parallel.wire/internal/api"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/internal/transport"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// defaultStateDir is $XDG_STATE_HOME/wire, else <os.UserCacheDir()>/wire/state
// (os.TempDir() if there is no cache dir).
func defaultStateDir() string {
	if d := os.Getenv("XDG_STATE_HOME"); d != "" {
		return filepath.Join(d, "wire")
	}
	d, err := os.UserCacheDir()
	if err != nil || d == "" {
		d = os.TempDir()
	}
	return filepath.Join(d, "wire", "state")
}

func runDaemon(args []string) int {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	stateDir := fs.String("state-dir", "", "state directory (default $XDG_STATE_HOME/wire, else <user cache dir>/wire/state)")
	socket := fs.String("socket", "", "API socket path (default $XDG_RUNTIME_DIR/wire/wire.sock, else <user cache dir>/wire/wire.sock)")
	tname := fs.String("transport", "local", "transport: local|podman")
	container := fs.String("container", "", "podman transport: container name")
	wirePath := fs.String("wire-path", "/wire", "podman transport: path of the wire binary inside the container")
	rtName := fs.String("runtime", "", "podman transport: podman|docker (default: detect)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "wire daemon: unexpected arguments")
		return 2
	}
	if *stateDir == "" {
		*stateDir = defaultStateDir()
	}
	if *socket == "" {
		*socket = wire.DefaultSocketPath()
	}
	var tr transport.Transport
	switch *tname {
	case "local":
		if msg := localTransportProblem(runtime.GOOS); msg != "" {
			fmt.Fprintln(os.Stderr, msg)
			return 2
		}
		tr = transport.NewLocal("")
	case "podman":
		if *container == "" {
			fmt.Fprintln(os.Stderr, "wire daemon: --transport podman requires --container")
			return 2
		}
		tr = transport.NewPodman(*container, *wirePath, *rtName)
	default:
		fmt.Fprintf(os.Stderr, "wire daemon: unknown transport %q\n", *tname)
		return 2
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	mgr, err := session.NewManager(session.Options{StateDir: *stateDir, Transport: tr, TransportName: *tname, Logger: logger})
	if err != nil {
		fmt.Fprintln(os.Stderr, "wire daemon:", err)
		return 1
	}
	ln, err := api.Listen(*socket)
	if err != nil {
		mgr.Close()
		fmt.Fprintln(os.Stderr, "wire daemon:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("wire daemon: socket %s\n", *socket)
	logger.Info("daemon started", "socket", *socket, "state_dir", *stateDir, "transport", *tname)
	srv := api.NewServer(mgr, logger)
	serr := srv.Serve(ctx, ln)
	logger.Info("shutting down")
	cerr := mgr.Close()
	if serr != nil {
		fmt.Fprintln(os.Stderr, "wire daemon:", serr)
		return 1
	}
	if cerr != nil {
		fmt.Fprintln(os.Stderr, "wire daemon: close:", cerr)
		return 1
	}
	return 0
}

// localTransportProblem returns a startup error message if the local
// transport cannot work on goos (the shim is linux-only), else "".
func localTransportProblem(goos string) string {
	if goos == "linux" {
		return ""
	}
	return "wire daemon: --transport local requires a linux host (the shim is linux-only); " +
		"use --transport podman --container NAME [--runtime podman|docker]"
}
