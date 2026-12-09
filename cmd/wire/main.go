// Command wire is the Parallel.Wire daemon, shim, CLI and event emitter.
package main

import (
	"fmt"
	"os"
)

var version = "dev"

const usage = `usage: wire <command> [flags]

commands:
  daemon   run the wire daemon (owns sessions, serves the JSON-RPC socket)
  run      run a command in a new session; relay its output, exit with its exit code
  events   print a session's events as NDJSON
  attach   attach a terminal to a pty session (or --new / --list)
  emit     write events from stdin to $WIRE_EVENT_FD
  shim     run the remote shim (internal; speaks the wire protocol on stdio, linux only)
  version  print version
  help     show this help

Run "wire <command> -h" for command flags.
`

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
	case "version", "--version", "-v":
		fmt.Println("wire", version)
		return 0
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0
	}
	fmt.Fprintf(os.Stderr, "wire: unknown command %q\n\n%s", args[0], usage)
	return 2
}
