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

## Sessions

Two kinds, chosen at `session.create`:

* `exec`: pipes for `stdin`, `stdout`, `stderr` plus `events`; own process group.
* `pty`: one bidirectional `pty` stream plus `events`; the child gets a new session and a pty.

For both, the child gets `WIRE_EVENT_FD=3`: write newline-delimited JSON
`{"type","stream","data"}` (max 64 KiB per line) to fd 3 to emit events.

## Events

The daemon wraps every event in an envelope it owns; anything the child claims for
`seq`, `ts`, `session` or `origin` is ignored. `seq` is per session, starts at 1
and is gapless.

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

Methods: `session.create`, `session.list`, `session.kill`, `session.input`,
`session.resize`, `session.snapshot`, `session.close_stdin`, `stream.subscribe`,
`events.subscribe`, `unsubscribe`.

## Build and test

Everything runs in a container; no local Go install is needed.

```
Install-Module InvokeBuild -Scope CurrentUser   # once
Invoke-Build Test      # gofmt -l, go vet, go test (CGO off) in the container
Invoke-Build Build     # cross-compile into dist/<os>-<arch>/wire[.exe]
Invoke-Build Clean     # remove dist/ (add -Purge to also drop the Go cache volumes)
Invoke-Build           # Test then Build
```

* Runtime detection: podman if on PATH, else docker. Override with
  `-Runtime docker|podman` or `WIRE_CONTAINER_RUNTIME`.
* Extra `go test` arguments: `Invoke-Build Test -TestArgs '-run','TestName','-v'`.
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

## Manual podman check

**This check is manual. It was not run in CI and has not been verified by the
author of this README.**

```
Invoke-Build Build
podman run -d --name wiretest -v ./dist/linux-amd64/wire:/wire:ro,Z docker.io/library/alpine:3 sleep infinity
```

Use `dist/linux-arm64/wire` on arm64 hosts. The binary is static, so alpine works
(debian:stable-slim also works).

1. Terminal 1: `wire daemon --transport podman --container wiretest`
   (add `--wire-path /wire` if the default path differs).
2. Terminal 2: `wire attach --new -- sh`
3. Type something, e.g. `stty size`.
4. Detach with Ctrl-].
5. `wire attach --list` shows the session; `wire attach <id>` re-attaches.
6. `exit` in the shell.
7. Inspect the recording directory under the state dir: `pty.cast` and `events.ndjson`.
8. Clean up: `podman rm -f wiretest`

## Out of scope / seams

SSH transport and bootstrap, PSWire PowerShell module, stream config file,
Bubble Tea UI, Landlock/seccomp, credential broker, diagnostics sidecar, MCP,
approval gates, redaction.
