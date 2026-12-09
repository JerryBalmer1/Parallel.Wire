# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.1.0] - 2026-12-08

First release. Parallel.Wire has not been security-audited.

### Added

- Protocol and process model: a yamux-based shim protocol (v1) between a host
  daemon and an in-container `wire shim`, with sessions of two kinds (`exec` and
  `pty`), an event channel on fd 3 (`WIRE_EVENT_FD=3`), and a daemon that owns the
  event envelope (`seq`, `ts`, `session`, `origin`) and treats the shim and the
  child as untrusted.
- Daemon with a JSON-RPC unix-socket API (`session.create`, `get`, `list`, `kill`,
  `input`, `resize`, `snapshot`, `close_stdin`, `start`, `wait`, `stream.subscribe`,
  `events.subscribe`, `unsubscribe`), recordings under the state directory
  (asciicast `pty.cast`, raw `stdout.log`/`stderr.log` with indexes,
  `events.ndjson`, `meta.json`), and local and container transports.
- CLI subcommands: `wire shim`, `daemon`, `attach`, `emit`, `run`, `events`, `wait`,
  `version [--json]`.
- Output is never cut: every byte a child wrote is delivered and recorded.
- Kill semantics with a grace period and the daemon's own decision on
  `session.killed`; bounded persistence (finished sessions leave memory after a
  count or age limit and are served from disk).
- Public Go client package `wire` (standard library only, enforced by a test):
  `Dial`, the session methods mirroring the JSON-RPC API, stream and event
  subscriptions, typed errors, `Snapshot.ComputeHash`.
- Windows-native controller: `daemon`, `attach`, `emit`, `run`, `events` and `wait`
  run on Windows against a container; `wire attach` enables VT processing on the
  console and restores it on exit.
- Container tests: `Invoke-Build TestContainer` (native daemon against a real alpine
  container, per runtime found) and `Invoke-Build TestEmbed`.
- Public in-process engine `wire/engine` (no daemon, no socket; no container library
  linked), with `LocalTransport`, `ContainerTransport` and `PipeTransport`, and the
  conformance suite `wire/engine/transporttest` for custom transports.
- Wait primitives: `session.wait` and `wire wait` (`--text`, `--regex`,
  `--stable-ms`, `--hash-not`, `--exited`) evaluated on screen changes, not by
  polling; `wire wait` exit codes 0, 124 (timeout), 1, 2.
- Recording options per session and as daemon defaults (`record.output`, `input`,
  `events`; `--record-output`, `--record-input`, `--record-events`), and the
  `not_recorded` (-32005) error.
- Snapshot-first attach: `stream.subscribe` with `snapshot:true` returns the screen
  and continues the live stream with no gap and no duplicate; `wire attach` uses it
  to repaint on re-attach.
- Windows socket directory guard: when the daemon creates the socket directory it
  sets an ACL that grants access only to the current user.
- `push_shim` for the container transport (daemon `--push-shim` and `--shim-dir DIR`;
  Go `engine.ContainerOptions{PushShim, ShimDir}`): copies the matching linux `wire`
  binary into the container at the wire path with no bind mount, makes it
  executable and verifies it with `wire version --json`; the copy is skipped when
  the binary there is identical. The binaries are found next to the daemon's
  executable (`<dir>/linux-amd64/wire`, `<dir>/linux-arm64/wire`) or in `--shim-dir`,
  with a clear error when none matches.
- Verified with the container's networking disabled (`--network none`) by
  `Invoke-Build TestContainer` on podman and docker.
- On Windows the daemon finds podman in its default install locations when it is
  not on PATH.
- Release packaging: `Invoke-Build Release` produces per-platform zips and a SHA-256
  checksums file under `dist/release/`.
- Documentation: README quickstart, platform table and security section,
  `docs/protocol.md`, `docs/trust-model.md`, `SECURITY.md`, `LICENSE` (MIT), and Go
  doc comments on every exported identifier of `wire`, `wire/engine` and
  `wire/engine/transporttest`.

### Changed

- The Windows socket-directory ACL is now inheritable for the current user
  (previously protected with no inheritance).
- The transport is reported as `container` (`podman` and `docker` remain CLI aliases
  that set the runtime); the container transport checks `wire version --json` and
  fails on a `proto_version` mismatch.
- A paused session that is never started ends with `start_timeout` (was
  `kill_timeout`).

### Platform support

- Linux amd64 and arm64: shim, daemon and CLI; tested in containers.
- Windows amd64: daemon and CLI controlling containers; tested.
- macOS arm64: builds only; untested and unsupported.
