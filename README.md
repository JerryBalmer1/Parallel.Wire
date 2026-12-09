# Parallel.Wire

Parallel.Wire (`wire`) **observes, records and remote-controls** processes running
inside a container (or other remote environment). It is not a policy engine:
containment is the container runtime's job. See [docs/trust-model.md](docs/trust-model.md).

Parallel.Wire has not been security-audited. See [Security](#security).

A host-side **daemon** talks to a tiny in-container **shim** over a single byte
pipe (for example `podman exec -i`). Sessions (a pty or plain exec process) are
spawned by the shim, their byte streams and an event channel are recorded by the
daemon, and clients drive them through a local JSON-RPC unix socket.

## Platforms

| platform | what runs | status |
|----------|-----------|--------|
| Linux amd64, arm64 | shim, daemon, CLI | supported; tested in containers |
| Windows amd64 | daemon and CLI, controlling containers (docker or podman) | supported; tested |
| macOS arm64 | builds only | untested, unsupported |

The shim is Linux-only: it runs inside the container. On Windows and macOS
`wire shim` prints "linux only" and exits 2.

## Quickstart (Windows, PowerShell, docker or podman)

You need docker or podman, [Invoke-Build](https://github.com/nightroman/Invoke-Build)
(`Install-Module InvokeBuild -Scope CurrentUser`) and git. The build runs Go inside a
container, so no local Go install is needed.

1. Clone and build. This produces `dist\windows-amd64\wire.exe` and the Linux
   binaries `dist\linux-amd64\wire` and `dist\linux-arm64\wire`:

   ```powershell
   git clone https://github.com/JerryBalmer1/parallel.wire
   cd parallel.wire
   Invoke-Build Build
   ```

   (The release zip `parallel.wire_<version>_windows_amd64.zip` holds only `wire.exe`.
   `--push-shim` needs the Linux binaries as well, so either build from source as
   above or unzip the matching Linux release zip so that `linux-amd64\wire` ends up
   next to the Windows binary directory, and pass that directory as `--shim-dir`.)

2. Start a container. Any image works; the Linux `wire` is copied into it for you:

   ```powershell
   docker run -d --name demo alpine:3 sleep 3600     # or: podman run ...
   ```

3. Start the daemon in its own terminal tab and leave it running. `--push-shim`
   copies the matching Linux binary (looked up in `--shim-dir`, here `dist`) to
   `/wire` in the container, verifies it with `wire version --json`, then starts the
   shim there. Use `--runtime podman` for podman:

   ```powershell
   $s = "$env:TEMP\wire"
   .\dist\windows-amd64\wire.exe daemon --transport container --container demo --runtime docker `
       --push-shim --shim-dir dist --socket "$s\run\wire.sock" --state-dir "$s\state"
   ```

   Without `--socket` the default is `%LOCALAPPDATA%\wire\wire.sock`
   (`<UserCacheDir>\wire\wire.sock`), or `$XDG_RUNTIME_DIR/wire/wire.sock` when that
   variable is set. The socket gets its own directory (`run`) so the daemon creates it and restricts it to your user; every client command below takes `--socket`; without it the
   default path is used.

4. In a second tab, run a command in the container. Output goes to stdout and
   stderr, `wire: session <id>` goes to stderr, and the exit code is the child's:

   ```powershell
   $s = "$env:TEMP\wire"
   .\dist\windows-amd64\wire.exe run --socket "$s\run\wire.sock" -- sh -c "echo hi"
   ```

5. Replay the session's events (NDJSON; `session.started` is seq 1) with the id
   printed in step 4:

   ```powershell
   .\dist\windows-amd64\wire.exe events --socket "$s\run\wire.sock" --from-seq 1 <session-id>
   ```

6. A pty session: create one and attach (detach with Ctrl-]; re-attach with
   `wire attach <id>`, `wire attach --list` lists sessions):

   ```powershell
   .\dist\windows-amd64\wire.exe attach --socket "$s\run\wire.sock" --new -- sh
   ```

7. Wait for screen text. In a third tab start a pty session with a chosen id (`wire
   run --pty` takes your terminal as the session's stdin until the child exits),
   and from the second tab wait for its text:

   ```powershell
   .\dist\windows-amd64\wire.exe run --socket "$s\run\wire.sock" --pty --id demo1 -- sh -c "sleep 3; echo build ok; sleep 30"
   .\dist\windows-amd64\wire.exe wait --socket "$s\run\wire.sock" --text "build ok" --timeout-ms 20000 demo1
   ```

   `wire wait` exits 0 when matched (it prints the screen lines), 124 on timeout.

8. Clean up: Ctrl-C the daemon, then `docker rm -f demo`. Recordings are under
   `$s\state\sessions\<id>\`.

`--push-shim` needs a Linux binary for the container's architecture (`linux-amd64` or
`linux-arm64`) in `--shim-dir`, or next to the `wire` executable in the `dist/`
layout (`<dir>/linux-amd64/wire`, `<dir>/linux-arm64/wire`); without a match the
daemon fails with a clear error. The copy is skipped when the binary already in the
container is identical (same version).

The container transport works with the container's networking disabled (`--network none`); verified by `Invoke-Build TestContainer` on podman and docker.

## Install as a library

Once `v0.1.0` is tagged (it is not published yet):

```
go get github.com/jerrybalmer1/parallel.wire@v0.1.0
```

* `github.com/jerrybalmer1/parallel.wire/wire`: client for the daemon's socket and
  the shared types. Standard library only (enforced by a test in `wire/deps_test.go`).
* `github.com/jerrybalmer1/parallel.wire/wire/engine`: the engine in your process
  (see below). It links no Docker or Podman library; the container transport runs the
  `docker`/`podman` CLI.
* `github.com/jerrybalmer1/parallel.wire/wire/engine/transporttest`: conformance
  suite for your own `engine.Transport`.

## Security

Parallel.Wire has not been security-audited. Read
[docs/trust-model.md](docs/trust-model.md) for what it does and does not protect
(it observes and records; containment is the container runtime's job) and
[SECURITY.md](SECURITY.md) for how to report a vulnerability.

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
wire daemon [--state-dir D] [--socket S] [--transport local|container|podman|docker] [--container C]
            [--wire-path P] [--runtime R] [--push-shim] [--shim-dir DIR] [--record-output BOOL] [--record-input BOOL] [--record-events BOOL]
wire attach [--socket S] [--detach-key K] [--new] [--cols N] [--rows N] [--list] [-- cmd args...] | [id]
wire emit   [--stream NAME] [--type TYPE] [--json]
wire run    [--socket S] [--pty] [--cols N] [--rows N] [--id ID]
            [--record-output BOOL] [--record-input BOOL] [--record-events BOOL] -- cmd args...
wire events [--socket S] [--from-seq N] [--stream NAME] [--type TYPE] SESSION_ID
wire wait   [--socket S] [--text T] [--regex R] [--stable-ms N] [--hash-not H] [--exited]
            [--timeout-ms N] [--json] SESSION_ID
wire version [--json]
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
wire wait --socket S --text 'build ok' --timeout-ms 60000 <id>
wire version --json
```

## Daemon transports and recording flags

`--transport` selects how the daemon reaches the shim:

* `local`: the shim as a local child process (Linux host only).
* `container`: `<runtime> exec -i <container> <wire-path> shim`. `--container` names
  the container, `--wire-path` the binary inside it (default `/wire`), `--runtime`
  `podman` or `docker`. On Windows the daemon also finds podman in its default
  install locations (for example `C:\Program Files\RedHat\Podman\podman.exe`)
  when it is not on PATH.
* `--push-shim` (Go: `engine.ContainerOptions{PushShim, ShimDir}`): before starting
  the shim, detect the container's architecture, copy the matching Linux `wire`
  binary into the container at the wire path (no bind mount), make it executable
  and verify it with `wire version --json`. The copy is skipped when the binary
  there is identical (same version). The binaries are looked up next to the
  daemon's executable (`<dir>/linux-amd64/wire`, `<dir>/linux-arm64/wire`, the
  `dist/` layout) or in `--shim-dir`. With no matching binary the daemon fails
  with a clear error.
* `podman` and `docker` are aliases for `container` that also set `--runtime`
  (`--transport docker` = `--transport container --runtime docker`).

The transport is reported as `container` in `Info.transport` and in event envelopes.
Before use, the container transport runs `<runtime> exec <container> <wire-path> version --json`
and fails with a clear error when `proto_version` differs from the host binary (or
when the container's binary is too old to print that JSON).

`--record-output` (default true), `--record-input` (default false) and
`--record-events` (default true) set the daemon-wide recording defaults; a
session can override them (see Recording layout). `wire version [--json]` prints
the version, or `{"version","proto_version","os","arch"}` with `--json`.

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
{"seq":2,"ts":"2026-01-01T12:00:00Z","session":"s1","transport":"container","origin":"child","type":"log","stream":"build","data":{"line":"compiling"}}
```

(Illustrative. `origin` is `child` or `daemon`; `session.started` is seq 1, so the
first child event of a session is seq 2.)

## Recording layout

Under the state dir (`--state-dir`):

```
<state>/daemon.ndjson            daemon-level events (e.g. protocol.violation)
<state>/sessions/<id>/pty.cast          asciicast v2 (pty sessions): "o" output, "r" resize, "i" input records
<state>/sessions/<id>/stdout.log, stderr.log  raw bytes (exec sessions)
<state>/sessions/<id>/stdin.log         raw stdin bytes (exec sessions, only if input is recorded)
<state>/sessions/<id>/*.log.idx         16-byte (ts_ns, offset) records, one index per .log file
<state>/sessions/<id>/events.ndjson   one envelope per line, append-only
<state>/sessions/<id>/meta.json       the session Info; written at create and at end
```

What is recorded is chosen per session with `session.create` `record:{output,input,events}`
(Go: `wire.CreateParams.Record`; `wire run --record-output/--record-input/--record-events BOOL`,
applied only when given). Absent options take the daemon defaults (`wire daemon
--record-*`), which default to output on, input off, events on.

| option | on | off |
|--------|----|-----|
| `output` | `pty.cast` "o" records (pty); `stdout.log`, `stderr.log` + `.idx` (exec) | none of those files; live streams and snapshots still work |
| `input` | pty input as `"i"` records in `pty.cast`; exec stdin to `stdin.log` + `stdin.log.idx` | nothing written (the default) |
| `events` | `events.ndjson` | no `events.ndjson`; live event subscriptions work, but replay from `from_seq >= 1` fails with `not_recorded` (-32005) |

For a pty session `pty.cast` exists when output or input is on, and holds only the
enabled kinds (plus resize records). `meta.json` is always written and its `record`
field states what was recorded. A snapshot of a finished session that has left memory
is rebuilt from `pty.cast` and needs output recorded, else `not_recorded`.

## JSON-RPC API

Over a unix socket: `$XDG_RUNTIME_DIR/wire/wire.sock` if that variable is set,
otherwise `<UserCacheDir>/wire/wire.sock`; mode 0600 (whoever can connect controls
every session). Override with `--socket`.

Methods: `session.create` (`paused`, `record`), `session.get`, `session.list` (optional `{all, limit}`),
`session.kill`, `session.input`, `session.resize`, `session.snapshot` (the snapshot
carries a `hash`), `session.close_stdin`, `session.start` (starts a paused session),
`session.wait`, `stream.subscribe` (pty `snapshot:true` returns the screen first, then
the live stream with no gap and no duplicate), `events.subscribe`, `unsubscribe`.
Details and error codes: [docs/protocol.md](docs/protocol.md).

### Waiting on a session

`session.wait` / `wire wait` blocks until a condition holds: `--text` (substring of
the screen text), `--regex` (RE2), `--stable-ms` (screen unchanged for that long),
`--hash-not` (snapshot hash differs from the given one) or `--exited`. The first
condition to hold wins. The screen conditions need a pty session; `--exited` also
works for exec sessions. The server evaluates conditions on screen changes, never by
polling. `--timeout-ms` defaults to 30 s, maximum 10 min. `wire wait` exits 0 when
matched, 124 on timeout, 1 when the session ended without a match or on any other
error, 2 on usage errors; it prints the screen lines, or the `WaitResult` JSON with
`--json`. See the "Run 3 additions" section of [docs/protocol.md](docs/protocol.md)
for the exact semantics.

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

`SubscribeEvents` follows a session's event envelopes. The client mirrors the
JSON-RPC methods: `Create`, `List`, `Get`, `Kill`, `Input`, `Resize`, `Snapshot`,
`CloseStdin`, `Start`, `Wait`, `SubscribeStream` (optionally with
`wire.StreamOptions{Snapshot: true}`; the snapshot is in `sub.Snapshot`) and
`SubscribeEvents`. `CreateParams.Record` takes `wire.RecordOptions` (use `wire.Bool`).
`Snapshot.ComputeHash()` recomputes the snapshot hash. See the package documentation
in `wire/` for the exact types.

## Embedding the engine

`github.com/jerrybalmer1/parallel.wire/wire/engine` runs the engine in your own
process: no daemon, no socket. You bring the byte pipe to a `wire shim` (the shim
runs on Linux only). Its methods mirror the socket client: `Create`, `List`, `Get`,
`Kill`, `Input`, `Resize`, `Snapshot`, `CloseStdin`, `Start`, `SubscribeStream`,
`SubscribeEvents`, `Wait`, `Close`. `wire/` stays standard-library only and
`wire/engine` imports no Docker or Podman library.

```go
tr := engine.PipeTransport(func(ctx context.Context) (io.ReadWriteCloser, error) {
    return openPipe(ctx) // e.g. stdio of `docker exec -i ctr /wire shim`
})
eng, err := engine.New(engine.Options{StateDir: stateDir, Transport: tr})
if err != nil { log.Fatal(err) }
defer eng.Close()

ctx := context.Background()
// Paused: the child runs, but its streams are held until Start, so subscribing
// first loses no output (stream subscriptions are live-only).
info, err := eng.Create(ctx, wire.CreateParams{
    Kind: "exec", Argv: []string{"sh", "-c", "echo hello"}, Paused: true,
})
if err != nil { log.Fatal(err) }
sub, err := eng.SubscribeStream(ctx, info.ID, "stdout")
if err != nil { log.Fatal(err) }
if err := eng.Start(ctx, info.ID); err != nil { log.Fatal(err) }
for item := range sub.C { os.Stdout.Write(item.Data) }
```

A complete program that pushes the Linux binary into a running container and runs a
command, with no daemon (`dist` is the build output directory holding `linux-amd64/wire`
and `linux-arm64/wire`):

```go
package main

import (
	"context"
	"log"
	"os"

	"github.com/jerrybalmer1/parallel.wire/wire"
	"github.com/jerrybalmer1/parallel.wire/wire/engine"
)

func main() {
	tr := engine.ContainerTransport(engine.ContainerOptions{
		Container: "demo",
		Runtime:   "docker", // or "podman"
		PushShim:  true,
		ShimDir:   "dist",
	})
	eng, err := engine.New(engine.Options{StateDir: "state", Transport: tr})
	if err != nil {
		log.Fatal(err)
	}
	defer eng.Close()

	ctx := context.Background()
	info, err := eng.Create(ctx, wire.CreateParams{
		Kind: "exec", Argv: []string{"sh", "-c", "echo hello"}, Paused: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	sub, err := eng.SubscribeStream(ctx, info.ID, "stdout")
	if err != nil {
		log.Fatal(err)
	}
	if err := eng.Start(ctx, info.ID); err != nil {
		log.Fatal(err)
	}
	for item := range sub.C {
		os.Stdout.Write(item.Data)
	}
}
```

Transports: `engine.LocalTransport(exe)` (shim as a local child process),
`engine.ContainerTransport(engine.ContainerOptions{Container, WirePath, Runtime, PushShim, ShimDir})`
and `engine.PipeTransport(open)`. `engine.Options` also takes `StateDir`,
`TransportName` (what `Info.transport` reports), `Logger`, `MaxSessions`,
`SubBuffer`, `KillGrace`, `ExitDrain`, `MaxFinished`, `FinishedTTL` and
`Record wire.RecordOptions` (the recording defaults).

### Writing a Transport

```go
type Transport interface {
    Start(ctx context.Context) (io.ReadWriteCloser, error)
}
```

`Start` opens one pipe to a fresh `wire shim` and returns it. Requirements:

* The pipe is 8-bit clean (every byte value passes unchanged; no newline or
  CRLF translation, no text framing).
* Closing the returned pipe ends the remote shim (the shim exits when its stdin
  closes), and `Start` honours cancellation of `ctx`.
* The remote side needs `cat`, `sh`, `sleep` and `kill` for the conformance suite.

Check an implementation with the conformance suite in
`github.com/jerrybalmer1/parallel.wire/wire/engine/transporttest`:

```go
func TestMyTransport(t *testing.T) {
    transporttest.Run(t, func(t *testing.T) engine.Transport { return newMyTransport(t) })
}
```

It checks 8-bit cleanliness including all 256 byte values, 32 MiB in both directions
with a checksum, that `Close` ends the remote shim, and that `Start` honours context
cancellation.

## Windows

The controller side (`daemon`, `attach`, `emit`, `run`, `events`) runs natively on
Windows and on Linux. The shim is Linux-only (it runs in the container).

* On a Windows host use `wire daemon --transport container --container NAME --runtime docker|podman`
  (`--transport podman|docker` are aliases that also set the runtime).
  `--transport local` runs the shim as a local child process, needs a Linux host and
  fails at startup otherwise.
* The API is a unix-domain socket on Windows too. Mode bits are a no-op there; the
  boundary is an ACL the daemon sets on the socket's directory when it creates it
  (protected, inheritable for the current user): only the current user has access. A directory that already exists
  (for example one given with `--socket`) is not touched: make sure only you can reach it.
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
Invoke-Build TestEmbed     # separate Go module embeds wire/engine against a real container, no daemon (needs Build)
Invoke-Build Clean         # remove dist/ (add -Purge to also drop the Go cache volumes)
Invoke-Build Image         # build the build image
Invoke-Build               # default: Test, TestRace, Build, TestWindows, TestContainer, TestEmbed (in order)
Invoke-Build ?             # list tasks
```

* `TestWindows` needs Go on the host PATH and throws if it is missing. It runs with
  `CGO_ENABLED=0` on packages that have Go files for the host platform.
* `TestContainer` tests each runtime found (podman, docker), or only `-Runtime`. It
  starts an alpine:3 container with `dist/linux-<arch>/wire` mounted read-only at `/wire`
  (falls back to `cp`), runs the native `dist/` binary as
  `wire daemon --transport container ...`, then checks `wire run` (stdout/stderr/exit code),
  an fd-3 event via `wire events`, pty size, the recording files, `wire version --json`
  on host and in the container (same `proto_version`), the `container` transport name,
  `wire wait` (`--exited`, `--text`, timeout exit 124) and the recording options
  (`--record-output=false`, `--record-input=true`). It then runs the tagged Go suite
  `go test -tags containertest ./internal/ctest/...` from the host against the same
  container (env `WIRE_TEST_CONTAINER`, `WIRE_TEST_RUNTIME`, `WIRE_TEST_WIREPATH`; it
  fails, never skips, when they are missing). It always removes the container, the
  daemon and temp files, and throws after trying all runtimes if any check failed. It
  needs `dist/` from `Build` and a host Go toolchain, hence the default ordering.
* `TestEmbed` creates a temporary Go module outside the repo (with a `replace` to
  this checkout), embeds `wire/engine` over a `<runtime> exec -i <container> /wire shim`
  pipe and runs `sh -c 'echo embed-ok'` through it, with no daemon. It runs per runtime
  found like `TestContainer`, needs `dist/` and host Go, and throws if it fails.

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
| darwin/arm64 | `dist/darwin-arm64/wire` | builds only; untested, unsupported; `wire shim` prints "linux only" and exits 2 |

Linux binaries are static (CGO off), so they run in minimal images such as alpine.

## Release

`Invoke-Build Release` builds the targets above and packs them into zips under
`dist/release/`, named `parallel.wire_<version>_<os>_<arch>.zip` (for example
`parallel.wire_<version>_windows_amd64.zip`), together with `parallel.wire_<version>_checksums.txt` (SHA-256, `sha256sum` format).
Each zip holds the binary for its own OS and architecture only, so the Windows zip
contains just `wire.exe`.

Verify a download on Windows (PowerShell): compute the hash and compare it with the
line for that zip in the checksums file:

```powershell
Get-FileHash -Algorithm SHA256 .\parallel.wire_<version>_windows_amd64.zip
```

## Package layout

| package | role |
|---------|------|
| `cmd/wire` | CLI entry point and subcommands |
| `internal/proto` | wire protocol framing and messages |
| `internal/shim` | in-container shim |
| `internal/transport` | byte-pipe transports (local, container) |
| `wire` | public client for the JSON-RPC socket (standard library only) |
| `wire/engine` | public in-process engine: embed without a daemon or socket |
| `wire/engine/transporttest` | conformance suite for `engine.Transport` implementations |
| `internal/ctest` | container-tagged Go tests (`-tags containertest`), run by `TestContainer` |
| `internal/session` | daemon-side sessions and subscribers |
| `internal/record` | recordings |
| `internal/screen` | terminal screen state for snapshots |
| `internal/api` | JSON-RPC server |
| `internal/attach` | interactive attach client |

## Manual check: container transport (docker or podman)

Automated by `Invoke-Build TestContainer` and `Invoke-Build TestEmbed`. Verification
status (2026-12-08, Windows 11 host, Go 1.27.0): the default `Invoke-Build` (Test, TestRace,
Build, TestWindows, TestContainer, TestEmbed) passed. `TestContainer` and `TestEmbed` each ran
against **podman 5.8.10** (WSL machine) and **docker 29.5.3**, with all checks passing and no
skips. Podman is installed but was not on PATH by default here: the build script only tests
runtimes it finds on PATH, so put podman on PATH (it says so when one is missing). Still not
verified: Linux or macOS hosts, a rootless podman on a Linux host (the `:Z` relabel path), and
non-Windows behaviour of the socket directory (only the Windows ACL path was exercised).
<!-- lead: verification status -->

```
Invoke-Build Build
docker run -d --name wiretest -v ./dist/linux-amd64/wire:/wire:ro docker.io/library/alpine:3 sleep infinity
```

Use `podman` (with `:ro,Z` on Linux hosts) instead of `docker` as needed, and
`dist/linux-arm64/wire` on arm64. The binary is static, so alpine works.

1. Terminal 1: `wire daemon --transport container --container wiretest --runtime docker --socket S`
   (add `--wire-path /wire` if the default path differs).
2. Terminal 2: `wire run --socket S -- sh -c 'echo out; echo err >&2; exit 3'`; check the output and exit code 3.
3. `wire run --socket S --pty --cols 100 --rows 30 -- stty size` prints `30 100`.
4. `wire events --socket S --from-seq 1 <id>` shows the session's events.
5. Inspect `<state>/sessions/<id>/`: `events.ndjson`, `meta.json`, `stdout.log` or `pty.cast`.
6. Optional: `wire version --json` on the host and `docker exec wiretest /wire version --json`
   report the same `proto_version`; `wire wait --socket S --exited <id>` returns 0 for an ended session.
7. Clean up: `docker rm -f wiretest`

## Manual check: wire attach in Windows Terminal

Run these in Windows Terminal (PowerShell) from the repo root after `Invoke-Build Build`.
Docker is used; replace `docker` with `podman` if you prefer.

1. Start a container with the linux binary read-only at /wire:
   `docker run -d --name wiretest -v "${PWD}/dist/linux-amd64/wire:/wire:ro" alpine:3 sleep 3600`
2. Start the daemon (leave this tab open):
   `.\dist\windows-amd64\wire.exe daemon --transport container --container wiretest --runtime docker`
3. In a second Windows Terminal tab, create and attach a pty session:
   `.\dist\windows-amd64\wire.exe attach --new -- sh`
4. Type `echo hello; stty size` and Enter. Check that colors and cursor keys work
   (try `ls --color`, then arrow-up for history).
5. Detach with Ctrl-]. The terminal returns to normal and prints
   `[detached] session <id> is still running; re-attach with: wire attach <id>`.
6. List sessions: `.\dist\windows-amd64\wire.exe attach --list` (state `running`).
7. Re-attach: `.\dist\windows-amd64\wire.exe attach <id>`. The previous screen is
   repainted first (as text only: colours and attributes are not restored), then the
   session goes live. Press Enter for a prompt, then run `echo again`.
8. Type `exit` and Enter. The client prints `[session exited]` and the prompt returns.
9. `.\dist\windows-amd64\wire.exe attach --list` now shows the session as `exited`.
10. Clean up: Ctrl-C the daemon in its tab, then `docker rm -f wiretest`.

## Out of scope / seams

SSH transport and bootstrap, PSWire PowerShell module, stream config file,
Bubble Tea UI, Landlock/seccomp, credential broker, diagnostics sidecar, MCP,
approval gates, redaction.
