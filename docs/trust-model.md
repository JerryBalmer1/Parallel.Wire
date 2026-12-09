# Trust model

* The shim runs beside untrusted code: treat it as hostile. Everything it sends
  is a claim. The daemon validates every frame, caps frame size (64 KiB) and
  stream count, and never decides anything based only on what the shim
  reported (e.g. a `session.killed` is the daemon's own decision, with its own
  timeout, even if the shim never confirms).
* Only the daemon opens yamux streams. An inbound stream is a protocol
  violation: that connection dies, the daemon stays up.
* Anything a child writes, including events, is a claim. The daemon stamps
  identity, sequence, time and origin.
* A slow or hostile *subscriber* must not slow a session: per-subscriber bounded
  buffers, drop and mark.
* Parallel.Wire observes, records and remote-controls. It does not enforce
  policy; containment is the container runtime's job.
* The API socket is a unix socket with mode 0600; whoever can connect controls
  every session. On Windows the mode bits are a no-op: the boundary is an ACL on
  the socket's directory, when the daemon creates it (protected from the parent; the current-user entry is inherited by files created inside), granting access only to
  the current user.
* The embedded engine (`wire/engine`) has no socket at all: whoever holds the
  `*engine.Engine` controls every session, and the pipe given to it is the same
  trust boundary as the daemon's: the shim at the other end is treated as hostile.
* Session recordings can contain secrets. Output is recorded by default; input
  (keystrokes, stdin) is recorded only when asked for (`record.input`), because
  typed passwords would end up on disk. `meta.json` states what was recorded.
