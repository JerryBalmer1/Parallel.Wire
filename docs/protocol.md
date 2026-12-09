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
5. After the child exits and all output streams are drained and closed (drain
   bounded to 2 s after exit, for background processes holding pipes), the shim
   sends `exited{id,code,signal}` (`code` -1 and `signal` set if killed by one).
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
