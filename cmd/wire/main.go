// Command wire is the Parallel.Wire daemon, shim, CLI and event emitter.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

var version = "dev"

const usage = `usage: wire <command> [flags]

commands:
  daemon   run the wire daemon (owns sessions, serves the JSON-RPC socket)
  run      run a command in a new session; relay its output, exit with its exit code
  events   print a session's events as NDJSON
  wait     wait until a pty screen shows text / is stable / changed, or a session exited
  attach   attach a terminal to a pty session (or --new / --list)
  emit     write events from stdin to $WIRE_EVENT_FD
  shim     run the remote shim (internal; speaks the wire protocol on stdio, linux only)
  version  print version
  help     show this help

Run "wire <command> -h" for command flags.
`

// runVersion prints "wire <version>", or with --json one line of
// wire.VersionInfo.
func runVersion(args []string) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print one line of JSON: version, proto_version, os, arch")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "usage: wire version [--json]")
		return 2
	}
	if *asJSON {
		b, _ := json.Marshal(wire.VersionInfo{Version: version, ProtoVersion: proto.Version, OS: runtime.GOOS, Arch: runtime.GOARCH})
		fmt.Println(string(b))
		return 0
	}
	fmt.Println("wire", version)
	return 0
}

func main() { os.Exit(run(os.Args[1:])) }

// run returns the process exit code: 0 ok, 1 runtime error, 2 usage error.
func run(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	rest := args[1:]
	switch args[0] {
	case "shim":
		return runShim(rest)
	case "daemon":
		return runDaemon(rest)
	case "run":
		return runRun(rest)
	case "events":
		return runEvents(rest)
	case "attach":
		return runAttach(rest)
	case "emit":
		return runEmitCmd(rest)
	case "wait":
		return runWait(rest)
	case "version", "--version", "-v":
		return runVersion(rest)
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0
	}
	fmt.Fprintf(os.Stderr, "wire: unknown command %q\n\n%s", args[0], usage)
	return 2
}
