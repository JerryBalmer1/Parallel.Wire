# Parallel.Wire

Parallel.Wire (`wire`) **observes, records and remote-controls** processes running
inside a container (or other remote environment). It is not a policy engine:
containment is the container runtime's job. See [docs/trust-model.md](docs/trust-model.md).

A host-side **daemon** talks to a tiny in-container **shim** over a single byte
pipe (for example `podman exec -i`). Sessions (a pty or plain exec process) are
spawned by the shim, their byte streams and an event channel are recorded by the
daemon, and clients drive them through a local JSON-RPC unix socket.

## Architecture

```
  host                                              container / remote
 +--------------------------------------+         +---------------------------+
 | wire attach / wire emit / other      |         |  wire shim                |
 |  clients                             |         |   spawns children:        |
 |     |  JSON-RPC over unix socket     |         |    pty  -> pty stream     |
 |     v  (mode 0600)                   |         |    exec -> stdin/out/err  |
 |  wire daemon                         |  yamux  |    fd 3 -> events stream  |
 |   - sessions: byte streams +         |<------->|                           |
 |     event channel, recordings        | one byte|  (shim is treated as      |
 |   - owns seq / ts / session / origin | pipe    |   hostile by the daemon)  |
 +--------------------------------------+         +---------------------------+
```

The daemon is the yamux client and the only side that opens streams. Details:
[docs/protocol.md](docs/protocol.md).

## Subcommands

```
wire shim                      # runs in the container; speaks the protocol on stdio (linux only)
wire daemon [--state-dir D] [--socket S] [--transport T] [--container C] [--wire-path P] [--runtime R]
wire attach [--socket S] [--detach-key K] [--new] [--cols N] [--rows N] [--list] [-- cmd args...] | [id]
wire emit   [--stream NAME] [--type TYPE] [--json]
wire run    [--socket S] [--pty] [--cols N] [--rows N] [--id ID] -- cmd args...
wire events [--socket S] [--from-seq N] [--stream NAME] [--type TYPE] SESSION_ID
```

Examples:

```
wire daemon --transport local                 # shim as a local child process
wire attach --new -- sh                       # new pty session running sh, attached
wire attach --list                            # list sessions
wire attach <id>                              # attach to an existing session
make build 2>&1 | wire emit --stream build    # turn piped lines into events
```

The default detach key is **Ctrl-]**.

`wire run` creates a session, streams its output (stdout and stderr stay separate
for exec sessions; `--pty` gives a pty of `--cols` x `--rows`), prints a
`wire: session <id>` line on stderr, and exits with the child's exit code. `--id`
chooses the session id.

`wire events` prints a session's events as NDJSON, replaying from `--from-seq`
(default 1) and filtering by `--stream` and `--type`.

```
wire run --socket S -- sh -c 'echo out; echo err >&2; exit 3'
wire run --socket S --pty --cols 100 --rows 30 -- stty size
wire events --socket S --from-seq 1 <id>
```

## Sessions

Two kinds, chosen at `session.create`:

* `exec`: pipes for `stdin`, `stdout`, `stderr` plus `events`; own process group.
* `pty`: one bidirectional `pty` stream plus `events`; the child gets a new session and a pty.

For both, the child gets `WIRE_EVENT_FD=3`: write newline-delimited JSON
`{"type","stream","data"}` (max 64 KiB per line) to fd 3 to emit events.

## Events

The daemon wraps every event in an envelope it owns; anything the child claims for
`seq`, `ts`, `session` or `origin` is ignored. `seq` is per session, starts at 1
and is gapless (`session.started` is seq 1, so the first child event is seq 2).

```json
{"seq":2,"ts":"2026-01-01T12:00:00Z","session":"s1","transport":"podman","origin":"child","type":"log","stream":"build","data":{"line":"compiling"}}
```

(Illustrative. `origin` is `child` or `daemon`; `session.started` is seq 1, so the
first child event of a session is seq 2.)

## Recording layout

Under the state dir (`--state-dir`):

```
<state>/daemon.ndjson            daemon-level events (e.g. protocol.violation)
<state>/sessions/<id>/pty.cast          asciicast v2 (pty sessions)
<state>/sessions/<id>/stdout.log, stderr.log  raw bytes (exec sessions)
<state>/sessions/<id>/stdout.log.idx, stderr.log.idx  16-byte (ts_ns, offset) records
<state>/sessions/<id>/events.ndjson   one envelope per line, append-only
```

## JSON-RPC API

Over a unix socket: `$XDG_RUNTIME_DIR/wire/wire.sock` if that variable is set,
otherwise `<UserCacheDir>/wire/wire.sock`; mode 0600 (whoever can connect controls
every session). Override with `--socket`.

Methods: `session.create`, `session.get`, `session.list` (optional `{all, limit}`), `session.kill`, `session.input`,
`session.resize`, `session.snapshot`, `session.close_stdin`, `stream.subscribe`,
`events.subscribe`, `unsubscribe`.

## Go client package

`import "github.com/jerrybalmer1/parallel.wire/wire"` is a public client for the
JSON-RPC socket. It depends only on the Go standard library.

```go
ctx := context.Background()
c, err := wire.Dial(ctx, socketPath)
if err != nil { log.Fatal(err) }
defer c.Close()
info, err := c.Create(ctx, wire.CreateParams{Kind: "exec", Argv: []string{"make", "build"}})
if err != nil { log.Fatal(err) }
sub, err := c.SubscribeStream(ctx, info.ID, "stdout")
if err != nil { log.Fatal(err) }
for item := range sub.C { /* stream bytes */ _ = item }
```

`SubscribeEvents` follows a session's event envelopes. See the package documentation
in `wire/` for the exact types.

## Windows

The controller side (`daemon`, `attach`, `emit`, `run`, `events`) runs natively on
Windows and on Linux. The shim is Linux-only (it runs in the container).

* On a Windows host use `wire daemon --transport podman --container NAME --runtime docker|podman`.
  `--transport local` runs the shim as a local child process, needs a Linux host and
  fails at startup otherwise.
* The API is a unix-domain socket on Windows too. Mode 0600 is a no-op there; the
  directory under the user's profile is the access boundary.
* `wire attach` on Windows enables VT input and output processing on the console and
  restores the original console modes on exit.

## Build and test

Everything but TestWindows runs in a container; no local Go install is needed for those.

```
Install-Module InvokeBuild -Scope CurrentUser   # once
Invoke-Build Test          # gofmt -l, go vet, go test (CGO off) in the container
Invoke-Build TestRace      # go test -race ./... in the container (CGO_ENABLED=1)
Invoke-Build Build         # cross-compile into dist/<os>-<arch>/wire[.exe]
Invoke-Build TestWindows   # go vet + go test of the Windows-buildable packages, HOST Go toolchain
Invoke-Build TestContainer # native daemon vs a real alpine container, per runtime found (needs Build)
Invoke-Build Clean         # remove dist/ (add -Purge to also drop the Go cache volumes)
Invoke-Build Image         # build the build image
Invoke-Build               # default: Test, TestRace, Build, TestWindows, TestContainer (in order)
Invoke-Build ?             # list tasks
```

* `TestWindows` needs Go on the host PATH and throws if it is missing. It runs with
  `CGO_ENABLED=0` on packages that have Go files for the host platform.
* `TestContainer` tests each runtime found (podman, docker), or only `-Runtime`. It
  starts an alpine:3 container with `dist/linux-<arch>/wire` mounted read-only at `/wire`
  (falls back to `cp`), runs the native `dist/` binary as
  `wire daemon --transport podman ...`, then checks `wire run` (stdout/stderr/exit code),
  an fd-3 event via `wire events`, pty size, and the recording files. It always removes
  the container, the daemon and temp files, and throws after trying all runtimes if any
  check failed. It needs `dist/` from `Build`, hence the default ordering.

* Runtime detection: podman if on PATH, else docker. Override with
  `-Runtime docker|podman` or `WIRE_CONTAINER_RUNTIME`.
* Extra `go test` arguments (Test and TestRace only): `Invoke-Build Test -TestArgs '-run','TestName','-v'`.
* The repo is bind-mounted at `/src`; the Go module and build caches live in the
  named volumes `wire-gomod` and `wire-gocache`. On podman with a Linux host the
  mount gets `:Z` for SELinux.
* Builds use `-trimpath -ldflags "-s -w -X main.version=<git describe, or dev>"`.

### Target matrix

| target | binary | notes |
|--------|--------|-------|
| linux/amd64 | `dist/linux-amd64/wire` | full (shim, daemon, attach, emit) |
| linux/arm64 | `dist/linux-arm64/wire` | full |
| windows/amd64 | `dist/windows-amd64/wire.exe` | daemon/attach/emit; `wire shim` prints "linux only" and exits 2 |
| darwin/arm64 | `dist/darwin-arm64/wire` | daemon/attach/emit; `wire shim` prints "linux only" and exits 2 |

Linux binaries are static (CGO off), so they run in minimal images such as alpine.

## Package layout

| package | role |
|---------|------|
| `cmd/wire` | CLI entry point and subcommands |
| `internal/proto` | wire protocol framing and messages |
| `internal/shim` | in-container shim |
| `internal/transport` | byte-pipe transports (local, podman, ...) |
| `internal/session` | daemon-side sessions and subscribers |
| `internal/record` | recordings |
| `internal/screen` | terminal screen state for snapshots |
| `internal/api` | JSON-RPC server |
| `internal/attach` | interactive attach client |

## Manual check: container transport (docker or podman)

Automated by `Invoke-Build TestContainer`. Verification status: the container tests
were run against **docker** on a Windows host. **podman is unverified** (not installed
where this was developed); the podman code paths are written but untested.

```
Invoke-Build Build
docker run -d --name wiretest -v ./dist/linux-amd64/wire:/wire:ro docker.io/library/alpine:3 sleep infinity
```

Use `podman` (with `:ro,Z` on Linux hosts) instead of `docker` as needed, and
`dist/linux-arm64/wire` on arm64. The binary is static, so alpine works.

1. Terminal 1: `wire daemon --transport podman --container wiretest --runtime docker --socket S`
   (add `--wire-path /wire` if the default path differs).
2. Terminal 2: `wire run --socket S -- sh -c 'echo out; echo err >&2; exit 3'`; check the output and exit code 3.
3. `wire run --socket S --pty --cols 100 --rows 30 -- stty size` prints `30 100`.
4. `wire events --socket S --from-seq 1 <id>` shows the session's events.
5. Inspect `<state>/sessions/<id>/`: `events.ndjson`, `meta.json`, `stdout.log` or `pty.cast`.
6. Clean up: `docker rm -f wiretest`

## Manual check: wire attach in Windows Terminal

Run these in Windows Terminal (PowerShell) from the repo root after `Invoke-Build Build`.
Docker is used; replace `docker` with `podman` if you prefer.

1. Start a container with the linux binary read-only at /wire:
   `docker run -d --name wiretest -v "${PWD}/dist/linux-amd64/wire:/wire:ro" alpine:3 sleep 3600`
2. Start the daemon (leave this tab open):
   `.\dist\windows-amd64\wire.exe daemon --transport podman --container wiretest --runtime docker`
3. In a second Windows Terminal tab, create and attach a pty session:
   `.\dist\windows-amd64\wire.exe attach --new -- sh`
4. Type `echo hello; stty size` and Enter. Check that colors and cursor keys work
   (try `ls --color`, then arrow-up for history).
5. Detach with Ctrl-]. The terminal returns to normal and prints
   `[detached] session <id> is still running; re-attach with: wire attach <id>`.
6. List sessions: `.\dist\windows-amd64\wire.exe attach --list` (state `running`).
7. Re-attach: `.\dist\windows-amd64\wire.exe attach <id>`. The screen starts blank,
   because the pty stream is live-only. Press Enter for a prompt, then run `echo again`.
8. Type `exit` and Enter. The client prints `[session exited]` and the prompt returns.
9. `.\dist\windows-amd64\wire.exe attach --list` now shows the session as `exited`.
10. Clean up: Ctrl-C the daemon in its tab, then `docker rm -f wiretest`.

## Out of scope / seams

SSH transport and bootstrap, PSWire PowerShell module, stream config file,
Bubble Tea UI, Landlock/seccomp, credential broker, diagnostics sidecar, MCP,
approval gates, redaction.
