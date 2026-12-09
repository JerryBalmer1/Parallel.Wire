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
  every session.
