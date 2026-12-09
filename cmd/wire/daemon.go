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

// warnIfDirNotCreated logs a warning when the socket's parent directory
// pre-existed (created is false), since its access control was left as found.
func warnIfDirNotCreated(logger *slog.Logger, socket string, created bool) {
	if !created {
		logger.Warn("socket directory was not created by the daemon; its access control was left as found",
			"dir", filepath.Dir(socket))
	}
}

func runDaemon(args []string) int {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	stateDir := fs.String("state-dir", "", "state directory (default $XDG_STATE_HOME/wire, else <user cache dir>/wire/state)")
	socket := fs.String("socket", "", "API socket path (default $XDG_RUNTIME_DIR/wire/wire.sock, else <user cache dir>/wire/wire.sock)")
	tname := fs.String("transport", "local", "transport: local|container|podman|docker (podman and docker select the container transport with that runtime)")
	container := fs.String("container", "", "container transport: container name")
	wirePath := fs.String("wire-path", "/wire", "container transport: path of the wire binary inside the container")
	rtName := fs.String("runtime", "", "container transport: podman|docker or a path (default: detect podman, then docker)")
	pushShim := fs.Bool("push-shim", false, "container transport: copy the matching linux wire binary into the container at --wire-path before starting the shim (no bind mount needed)")
	shimDir := fs.String("shim-dir", "", "container transport with --push-shim: directory holding the linux binaries (default: next to this executable)")
	recOut := fs.Bool("record-output", true, "record session output (pty.cast / stdout.log, stderr.log) unless a session says otherwise")
	recIn := fs.Bool("record-input", false, "record session input (pty.cast input records / stdin.log) unless a session says otherwise")
	recEv := fs.Bool("record-events", true, "record session events (events.ndjson) unless a session says otherwise")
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
	kind, rt, terr := resolveTransport(*tname, *rtName)
	if terr != nil {
		fmt.Fprintln(os.Stderr, "wire daemon:", terr)
		return 2
	}
	var tr transport.Transport
	switch kind {
	case "local":
		if msg := localTransportProblem(runtime.GOOS); msg != "" {
			fmt.Fprintln(os.Stderr, msg)
			return 2
		}
		tr = transport.NewLocal("")
	case "container":
		if *container == "" {
			fmt.Fprintf(os.Stderr, "wire daemon: --transport %s requires --container\n", *tname)
			return 2
		}
		tr = transport.NewContainerConfig(transport.ContainerConfig{
			Container: *container, WirePath: *wirePath, Runtime: rt, PushShim: *pushShim, ShimDir: *shimDir})
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	mgr, err := session.NewManager(session.Options{StateDir: *stateDir, Transport: tr, TransportName: kind, Logger: logger,
		Record: wire.RecordOptions{Output: wire.Bool(*recOut), Input: wire.Bool(*recIn), Events: wire.Bool(*recEv)}})
	if err != nil {
		fmt.Fprintln(os.Stderr, "wire daemon:", err)
		return 1
	}
	ln, created, err := api.ListenDir(*socket)
	if err != nil {
		mgr.Close()
		fmt.Fprintln(os.Stderr, "wire daemon:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fmt.Printf("wire daemon: socket %s\n", *socket)
	warnIfDirNotCreated(logger, *socket, created)
	logger.Info("daemon started", "socket", *socket, "state_dir", *stateDir, "transport", kind)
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
		"use --transport container --container NAME [--runtime podman|docker]"
}

// resolveTransport maps the --transport and --runtime flags to the transport
// kind ("local" or "container") and the container runtime ("" = detect).
// "podman" and "docker" are aliases for the container transport with that
// runtime; an explicit --runtime that differs from the alias is an error.
func resolveTransport(name, runtimeFlag string) (kind, rt string, err error) {
	switch name {
	case "local":
		return "local", runtimeFlag, nil
	case "container":
		return "container", runtimeFlag, nil
	case "podman", "docker":
		if runtimeFlag != "" && runtimeFlag != name {
			return "", "", fmt.Errorf("--transport %s conflicts with --runtime %s", name, runtimeFlag)
		}
		return "container", name, nil
	}
	return "", "", fmt.Errorf("unknown transport %q (want local|container|podman|docker)", name)
}
