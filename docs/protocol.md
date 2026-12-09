# Parallel.Wire wire protocol (v1, frozen)

Implemented in `internal/proto`. The daemon (host) is the yamux **client**; the
shim (remote) is the yamux **server**, over one 8-bit-clean byte pipe obtained
from a `Transport`. The shim is hostile.

## Framing

Control messages and stream headers are frames: 4-byte big-endian length, then
that many bytes of JSON. Length 0 and length > 64 KiB (65536) are protocol
violations; an oversize length is rejected before the body is read.
Decoders are strict: unknown fields, unknown `type`, trailing data and
out-of-range values are errors.

## Streams

* Only the daemon opens yamux streams. A stream accepted by the daemon is a
  protocol violation.
* First stream opened = **control**, bidirectional, carries frames only.
* Every other stream starts with a header frame `{"id","stream"}` written by the
  daemon, then raw unframed bytes. One yamux stream per session stream:

| kind | streams (daemon opens) | direction |
|------|------------------------|-----------|
| exec | `stdin` d->s, `stdout` s->d, `stderr` s->d, `events` s->d | |
| pty  | `pty` bidirectional, `events` s->d | |

## Control messages (`"type"` tag)

daemon -> shim: `hello{proto_version}`, `spawn{id,kind,argv,env,cwd,cols,rows}`,
`open{id,stream}`, `resize{id,cols,rows}`, `signal{id,sig}`, `close_stdin{id}`.
shim -> daemon: `hello{proto_version}`, `spawned{id}`, `exited{id,code,signal}`,
`error{id,message}`.

`spawned` and `error` are additions made while freezing: the daemon must know a
child exists before it opens streams. Any other message in a given direction is a
violation. `sig` is one of INT TERM KILL HUP QUIT USR1 USR2. `kind` is `exec`
or `pty`; pty requires cols/rows in 1..10000, exec forbids them. Ids match
`[A-Za-z0-9._-]{1,64}`.

## Lifecycle

1. Daemon opens control, sends `hello`; shim answers `hello` (10 s timeout). A
   version mismatch makes both sides refuse; the shim exits non-zero.
2. `spawn`. The shim starts the child: exec -> pipes (own process group); pty ->
   a pty (new session). In both, fd 3 is a pipe for events and the environment
   gets `WIRE_EVENT_FD=3`. The shim answers `spawned` (or `error`) and does NOT
   read child output yet.
3. For each stream of the kind, the daemon sends `open`, opens the yamux stream
   and writes the header. The header is authoritative; `open` is advisory and may
   arrive after the header. When all streams of a session are bound (10 s
   timeout, else the shim kills the child), the shim starts pumping.
4. Output streams carry raw child bytes; the shim closes each stream (FIN) at
   child-side EOF. The events stream carries the child's fd 3 bytes verbatim;
   the shim does not parse them. exec stdin: bytes from the stdin stream are
   written to the child; stream EOF or `close_stdin` closes the child's stdin.
5. After the child exits and every output stream has been fully drained and
   closed (FIN), the shim sends `exited{id,code,signal}` (`code` -1 and `signal`
   set if killed by one). Output is never cut: every byte the child wrote is
   delivered, however slowly the daemon reads. The only bound is an idle
   timeout: once the child has exited, an output pipe (stdout, stderr, events,
   pty master) still held open by a descendant is abandoned (its stream FIN'd)
   only after 2 s with nothing readable from it; the timer restarts after every
   successful read and never runs while the shim is blocked writing to the
   daemon (backpressure).
   The daemon waits for `exited`, then for stream EOFs (bounded), then finishes.
6. `resize` applies to pty sessions; `signal` goes to the child's process group.
7. When control closes or yamux dies, the shim kills all children and exits.

## Daemon-side violations

Shim opens a stream; shim sends an invalid/oversize/unknown frame; `spawned` or
`exited` for an unknown or already-finished id; version mismatch; oversize
event line is NOT a violation (it becomes `wire.invalid_event`). On violation
the daemon records `protocol.violation` (in `<state>/daemon.ndjson` and in every
session on that connection), closes that connection, marks its sessions killed,
and keeps running; the next `Create` starts a fresh shim.

## Events

Child writes newline-delimited JSON to fd 3: `{"type","stream","data"}`, max
64 KiB per line. The daemon wraps each into an envelope
`{seq,ts,session,transport,origin,type,stream,data}` it owns. `seq` is per
session, starts at 1, is gapless, and is shared by child and daemon events (the
daemon's `session.started` is seq 1). Child-claimed seq/ts/session/origin are
ignored. Invalid or oversize lines become a daemon `wire.invalid_event`.

## Kill, exit and persistence semantics

* `session.kill` with a signal other than KILL only delivers it: the daemon
  emits `session.signaled{sig}` and the state stays `running`, with no timer.
  KILL (or an empty sig) also emits `session.signaled{sig:"KILL"}` and starts
  KillGrace.
* If the shim reports `exited` at any time, including after a signal or KILL,
  the session ends as `exited` with its code/signal and `session.exited` is
  always emitted.
* State `killed` plus `session.killed{reason}` appears only when the DAEMON ends
  the session itself: `kill_timeout` (KILL sent, no `exited` within KillGrace),
  `connection_lost`, `protocol_violation`, `daemon_restart` (daemon shutdown, or
  startup recovery of a session left running) and `spawn_failed`.
* After `exited`, bytes the shim already sent are always read and recorded. A
  stream that stays open is abandoned only after ExitDrain (default 5 s) with
  no bytes arriving; the timer resets on every read.
* Each session has `meta.json` (the Info), written atomically at create and at
  end. Finished sessions leave memory after MaxFinished (256) or FinishedTTL
  (10 min), whichever comes first. `Get`, event replay and `Snapshot` (rebuilt
  by replaying `pty.cast`, including resize records) then read from disk;
  operations needing a live session return not_running.
* `session.list` takes optional `{all, limit}`: default is in-memory sessions,
  `all` also lists on-disk ones; newest first.
* On daemon start, any on-disk session whose meta says `running` gets
  `session.killed{reason:"daemon_restart"}` appended with the next seq.

## Client API additions (JSON-RPC)

* `session.get{session}` returns the `Info` (-32001 if unknown).
* `session.create` accepts `paused:true`: the session and its child start, but the
  byte streams are not opened until `session.start{session}`, so a client can
  subscribe first and lose no output (stream subscriptions are live-only). An
  unstarted paused session is ended by the daemon after 8 s (`kill_timeout`).
* Error codes: -32001 not found, -32602 invalid, -32002 not running, -32003
  limit reached, -32004 manager closed, -32000 other.
