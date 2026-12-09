package session

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
	"github.com/jerrybalmer1/parallel.wire/internal/screen"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

var eventTypeRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

// sess is one session. mu guards all mutable fields; lock order is
// conn.mu -> sess.mu is never nested (they are taken separately).
type sess struct {
	m    *Manager
	c    *conn // nil for on-disk (finished) sessions
	id   string
	kind string
	argv []string
	dir  string

	mu       sync.Mutex
	state    string
	cols     int
	rows     int
	started  time.Time
	ended    time.Time
	exitCode *int
	signal   string
	seq      uint64
	done     bool // finalized: logs closed, subscribers closed

	spawned       bool
	startedEmit   bool // session.started emitted (seq 1); kill refused before
	exitedMsg     bool
	killTimer     *time.Timer
	paused        bool        // created Paused: streams not yet opened (guarded by mu)
	pauseTimer    *time.Timer // ends a paused session nobody started
	draining      atomic.Bool // shim reported exited: streams are read until idle for ExitDrain
	metaMu        sync.Mutex  // serializes meta.json writes (snapshot taken inside)
	stdinClosed   bool
	streamEnded   map[string]bool
	evlog         *record.EventLog
	cast          *record.Cast
	logs          map[string]*record.StreamLog
	scr           screen.Screen
	evSubs        map[*evSub]struct{}
	strSubs       map[string]map[*strSub]struct{}
	streams       map[string]yamuxStream
	inMu          sync.Mutex // serializes input writes
	spawnCh       chan error // spawned ack (nil) or error, buffered
	exitedCh      chan struct{}
	abortCh       chan struct{}
	abortOnce     sync.Once
	doneCh        chan struct{}
	readersWG     sync.WaitGroup
	runningStream bool

	rec     wire.Recorded // what is recorded for this session (resolved at create)
	waiters []*waiter     // pending session.wait calls (guarded by mu)
}

func newSess(m *Manager, c *conn, id string, p CreateParams) *sess {
	return &sess{
		m: m, c: c, id: id, kind: p.Kind, argv: append([]string(nil), p.Argv...),
		dir:         record.SessionDir(m.o.StateDir, id),
		state:       StateRunning,
		cols:        p.Cols,
		rows:        p.Rows,
		started:     time.Now().UTC(),
		rec:         p.Record.Resolve(m.defaultRecord()),
		streamEnded: map[string]bool{},
		logs:        map[string]*record.StreamLog{},
		evSubs:      map[*evSub]struct{}{},
		strSubs:     map[string]map[*strSub]struct{}{},
		streams:     map[string]yamuxStream{},
		spawnCh:     make(chan error, 1),
		exitedCh:    make(chan struct{}),
		abortCh:     make(chan struct{}),
		doneCh:      make(chan struct{}),
	}
}

// openRecordings creates the on-disk recording files.
func (s *sess) openRecordings() error {
	// MkdirAll tolerates an existing dir; uniqueness was checked by the caller.
	if err := mkdirPrivate(s.dir); err != nil {
		return err
	}
	var err error
	if s.rec.Events {
		if s.evlog, err = record.NewEventLog(filepath.Join(s.dir, record.EventsFile)); err != nil {
			return err
		}
	}
	if s.kind == proto.KindPTY {
		// The screen model is always fed (snapshots and waits work without
		// recording); the cast exists when output or input is recorded.
		if s.rec.Output || s.rec.Input {
			if s.cast, err = record.NewCastOpts(filepath.Join(s.dir, record.CastFile), s.cols, s.rows, nil, s.started, s.rec.Output); err != nil {
				return err
			}
		}
		s.scr = screen.New(s.cols, s.rows)
		return nil
	}
	if s.rec.Output {
		for _, n := range []string{proto.StreamStdout, proto.StreamStderr} {
			l, err := record.NewStreamLog(filepath.Join(s.dir, n+".log"))
			if err != nil {
				return err
			}
			s.logs[n] = l
		}
	}
	if s.rec.Input {
		l, err := record.NewStreamLog(filepath.Join(s.dir, record.StdinFile))
		if err != nil {
			return err
		}
		s.logs[proto.StreamStdin] = l
	}
	return nil
}

// ---- events -------------------------------------------------------------------

// emitLocked stamps, persists (BEFORE fan-out) and fans out one envelope.
// s.mu must be held.
func (s *sess) emitLocked(origin, typ, stream string, data any) {
	if s.done {
		return
	}
	var raw json.RawMessage
	switch d := data.(type) {
	case nil:
	case json.RawMessage:
		raw = d
	default:
		if b, err := json.Marshal(d); err == nil {
			raw = b
		}
	}
	s.seq++
	env := Envelope{Seq: s.seq, TS: time.Now().UTC(), Session: s.id, Transport: s.m.o.TransportName,
		Origin: origin, Type: typ, Stream: stream, Data: raw}
	if s.evlog != nil {
		if err := s.evlog.Append(env); err != nil {
			s.m.log.Warn("event log append failed", "session", s.id, "err", err)
		}
	}
	for sub := range s.evSubs {
		if sub.match(env) {
			sub.q.push(env)
		}
	}
}

func (s *sess) emitDaemon(typ string, data any) {
	s.mu.Lock()
	s.emitLocked(OriginDaemon, typ, "", data)
	s.mu.Unlock()
}

func (s *sess) invalidEvent(reason string, n int) {
	s.emitDaemon(EvInvalidEvent, map[string]any{"reason": reason, "bytes": n})
}

// handleLine processes one complete line from the events stream.
func (s *sess) handleLine(line []byte) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(line, &m); err != nil || m == nil {
		s.invalidEvent("not a JSON object", len(line))
		return
	}
	var typ string
	if raw, ok := m["type"]; !ok {
		s.invalidEvent("missing type", len(line))
		return
	} else if err := json.Unmarshal(raw, &typ); err != nil || !eventTypeRe.MatchString(typ) {
		s.invalidEvent("invalid type", len(line))
		return
	}
	lt := strings.ToLower(typ)
	for _, p := range []string{"session.", "protocol.", "wire."} {
		if strings.HasPrefix(lt, p) {
			s.invalidEvent("reserved event type prefix "+p, len(line))
			return
		}
	}
	var stream string
	if raw, ok := m["stream"]; ok && string(bytes.TrimSpace(raw)) != "null" {
		if err := json.Unmarshal(raw, &stream); err != nil || !proto.ValidStreamName(stream) {
			s.invalidEvent("invalid stream name", len(line))
			return
		}
	}
	var data json.RawMessage
	if raw, ok := m["data"]; ok && string(bytes.TrimSpace(raw)) != "null" {
		data = raw
	}
	s.mu.Lock()
	s.emitLocked(OriginChild, typ, stream, data)
	s.mu.Unlock()
}

// ---- stream readers --------------------------------------------------------------

// armDrain arms the idle deadline once the shim reported exited. It is called
// before every Read, i.e. after the daemon finished processing the previous
// chunk, so time spent recording/fanning out never counts as idle time.
func (s *sess) armDrain(st yamuxStream) {
	if s.draining.Load() {
		st.SetReadDeadline(time.Now().Add(s.m.o.ExitDrain))
	}
}

// beginDrain is called when the shim reported exited. Bytes already sent are
// still read; a stream that then stays silent for ExitDrain is abandoned.
func (s *sess) beginDrain() {
	s.draining.Store(true)
	d := time.Now().Add(s.m.o.ExitDrain)
	s.mu.Lock()
	streams := make([]yamuxStream, 0, len(s.streams))
	for _, st := range s.streams {
		streams = append(streams, st)
	}
	s.mu.Unlock()
	for _, st := range streams {
		st.SetReadDeadline(d)
	}
}

func (s *sess) readOutput(name string, rd yamuxStream) {
	defer s.readersWG.Done()
	buf := make([]byte, 32<<10)
	for {
		s.armDrain(rd)
		n, err := rd.Read(buf)
		if n > 0 {
			s.onData(name, buf[:n])
		}
		if err != nil {
			break
		}
	}
	s.streamEOF(name)
}

// onData: record first, then feed the screen, then fan out.
func (s *sess) onData(name string, p []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	if name == proto.StreamPTY {
		if s.cast != nil {
			if err := s.cast.Output(p); err != nil {
				s.m.log.Warn("cast write failed", "session", s.id, "err", err)
			}
		}
		if s.scr != nil {
			s.scr.Write(p)
			s.evalWaitersLocked()
		}
	} else if l := s.logs[name]; l != nil {
		if _, err := l.Write(p); err != nil {
			s.m.log.Warn("stream log write failed", "session", s.id, "stream", name, "err", err)
		}
	}
	subs := s.strSubs[name]
	if len(subs) == 0 {
		return
	}
	cp := append([]byte(nil), p...)
	for sub := range subs {
		sub.q.push(StreamItem{Data: cp})
	}
}

func (s *sess) streamEOF(name string) {
	s.mu.Lock()
	s.streamEnded[name] = true
	for sub := range s.strSubs[name] {
		sub.q.close()
	}
	delete(s.strSubs, name)
	s.mu.Unlock()
}

func (s *sess) readEvents(rd yamuxStream) {
	defer s.readersWG.Done()
	buf := make([]byte, 32<<10)
	var line []byte
	discarding := false
	for {
		s.armDrain(rd)
		n, err := rd.Read(buf)
		chunk := buf[:n]
		for len(chunk) > 0 {
			i := bytes.IndexByte(chunk, '\n')
			if discarding {
				if i < 0 {
					break
				}
				discarding = false
				chunk = chunk[i+1:]
				continue
			}
			var part []byte
			if i < 0 {
				part, chunk = chunk, nil
			} else {
				part, chunk = chunk[:i], chunk[i+1:]
			}
			if len(line)+len(part) > proto.MaxEventLine {
				s.invalidEvent("event line too long", len(line)+len(part))
				line = nil
				discarding = i < 0
				continue
			}
			line = append(line, part...)
			if i >= 0 {
				s.handleLine(line)
				line = line[:0]
			}
		}
		if err != nil {
			if len(line) > 0 && !discarding {
				s.handleLine(line)
			}
			break
		}
	}
	s.streamEOF(proto.StreamEvents)
}

// ---- lifecycle ----------------------------------------------------------------------

// abort decides the session is dead locally: records session.killed{reason}
// if it was still running AND the shim never reported exited (an exited report
// always wins: the session then ends as exited), force-closes its streams and
// lets run() finalize. reason is one of the Kill* constants; detail is free text.
func (s *sess) abort(reason, detail string) {
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return
	}
	if s.state == StateRunning && !s.exitedMsg {
		s.state = StateKilled
		d := map[string]any{"reason": reason}
		if detail != "" {
			d["detail"] = detail
		}
		s.emitLocked(OriginDaemon, EvSessionKilled, "", d)
	}
	s.evalWaitersLocked()
	s.mu.Unlock()
	s.forceClose()
	s.abortOnce.Do(func() { close(s.abortCh) })
}

func (s *sess) forceClose() {
	s.mu.Lock()
	streams := make([]yamuxStream, 0, len(s.streams))
	for _, st := range s.streams {
		streams = append(streams, st)
	}
	s.mu.Unlock()
	for _, st := range streams {
		st.SetDeadline(time.Now())
		st.Close()
	}
}

// run waits for the end of the session and finalizes it.
func (s *sess) run() {
	readersDone := make(chan struct{})
	go func() { s.readersWG.Wait(); close(readersDone) }()
	select {
	case <-s.exitedCh:
	case <-s.abortCh:
	}
	// After exited the readers drain until their streams end or stay idle for
	// ExitDrain (read deadlines, see armDrain). After a local abort the streams
	// were force-closed and only a short grace is allowed.
	select {
	case <-readersDone:
	case <-s.abortCh:
		t := time.NewTimer(2 * time.Second)
		select {
		case <-readersDone:
		case <-t.C:
		}
		t.Stop()
	}
	s.finalize()
}

func (s *sess) finalize() {
	s.forceClose()
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return
	}
	if s.state == StateRunning {
		s.state = StateExited
		code := -1
		if s.exitCode != nil {
			code = *s.exitCode
		}
		s.emitLocked(OriginDaemon, EvSessionExited, "", map[string]any{"code": code, "signal": s.signal})
	}
	s.ended = time.Now().UTC()
	s.done = true
	if s.killTimer != nil {
		s.killTimer.Stop()
	}
	s.evalWaitersLocked() // resolves every remaining waiter: the session is over
	if s.cast != nil {
		s.cast.Close()
	}
	for _, l := range s.logs {
		l.Close()
	}
	if s.evlog != nil {
		s.evlog.Close()
	}
	for sub := range s.evSubs {
		sub.q.close()
	}
	s.evSubs = map[*evSub]struct{}{}
	for _, subs := range s.strSubs {
		for sub := range subs {
			sub.q.close()
		}
	}
	s.strSubs = map[string]map[*strSub]struct{}{}
	s.mu.Unlock()
	if s.c != nil {
		s.c.remove(s)
	}
	s.m.active.Add(-1)
	s.writeMeta()
	close(s.doneCh)
	s.m.noteFinished(s)
}

// ---- control-plane events from the shim ------------------------------------------------

// killGraceExpired: KILL was sent and the shim never reported exited within
// KillGrace; the daemon ends the session itself (best-effort cleanup).
func (s *sess) killGraceExpired() {
	s.mu.Lock()
	if s.done || s.exitedMsg {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	if s.c != nil {
		s.c.send(&proto.Signal{ID: s.id, Sig: "KILL"}) // best effort
		s.c.noteForced(s.id)
	}
	s.abort(KillTimeout, "no exit within kill grace after KILL")
}

// ---- public operations -----------------------------------------------------------------

func (s *sess) info() Info {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := Info{ID: s.id, Kind: s.kind, Argv: append([]string(nil), s.argv...), Transport: s.m.o.TransportName,
		State: s.state, Signal: s.signal, Cols: s.cols, Rows: s.rows, Started: s.started, Ended: s.ended}
	rec := s.rec
	i.Record = &rec
	if s.exitCode != nil {
		c := *s.exitCode
		i.ExitCode = &c
	}
	return i
}

func (s *sess) running() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.done && !s.exitedMsg && s.state == StateRunning
}

// kill delivers sig. It never changes the state: the session only ends when
// the shim reports exited, or when the daemon gives up (KillGrace after KILL).
func (s *sess) kill(sig string) error {
	if sig == "" {
		sig = "KILL"
	}
	if !proto.ValidSignal(sig) {
		return fmt.Errorf("%w: signal %q", ErrInvalid, sig)
	}
	s.mu.Lock()
	if s.done || s.exitedMsg || s.c == nil || !s.startedEmit || s.state != StateRunning {
		s.mu.Unlock()
		return ErrNotRunning
	}
	s.emitLocked(OriginDaemon, EvSessionSignaled, "", map[string]any{"sig": sig})
	if sig == "KILL" && s.killTimer == nil {
		s.killTimer = time.AfterFunc(s.m.o.KillGrace, s.killGraceExpired)
	}
	s.mu.Unlock()
	return s.c.send(&proto.Signal{ID: s.id, Sig: sig})
}

func (s *sess) input(data []byte) error {
	name := proto.StreamStdin
	if s.kind == proto.KindPTY {
		name = proto.StreamPTY
	}
	s.mu.Lock()
	st := s.streams[name]
	dead := s.done || s.exitedMsg || s.stdinClosed
	s.mu.Unlock()
	if st == nil || dead {
		return ErrNotRunning
	}
	s.inMu.Lock()
	defer s.inMu.Unlock()
	for len(data) > 0 {
		chunk := data
		if len(chunk) > 32<<10 {
			chunk = chunk[:32<<10]
		}
		st.SetWriteDeadline(time.Now().Add(writeTimeout))
		n, err := st.Write(chunk)
		s.recordInput(chunk[:n]) // exactly the bytes that were written
		if err != nil {
			return fmt.Errorf("%w: %v", ErrNotRunning, err)
		}
		data = data[n:]
	}
	return nil
}

// recordInput writes written input bytes to the recording (input option on).
func (s *sess) recordInput(p []byte) {
	if len(p) == 0 || !s.rec.Input {
		return
	}
	if s.kind == proto.KindPTY {
		if s.cast != nil {
			if err := s.cast.Input(p); err != nil && !errors.Is(err, os.ErrClosed) {
				s.m.log.Warn("cast input write failed", "session", s.id, "err", err)
			}
		}
	} else if l := s.logs[proto.StreamStdin]; l != nil {
		if _, err := l.Write(p); err != nil && !errors.Is(err, os.ErrClosed) {
			s.m.log.Warn("stdin log write failed", "session", s.id, "err", err)
		}
	}
}

func (s *sess) closeStdin() error {
	if s.kind != proto.KindExec {
		return fmt.Errorf("%w: close_stdin on a pty session", ErrInvalid)
	}
	s.mu.Lock()
	if s.stdinClosed {
		s.mu.Unlock()
		return nil
	}
	if s.done || s.exitedMsg {
		s.mu.Unlock()
		return ErrNotRunning
	}
	s.stdinClosed = true
	st := s.streams[proto.StreamStdin]
	s.mu.Unlock()
	if st != nil {
		// The stream FIN is ordered after the data already written, so the shim
		// closes the child's stdin only after delivering every byte. A control
		// message could overtake that data and lose the tail, so it is sent only
		// when there is no stream yet (paused session).
		s.inMu.Lock()
		st.Close()
		s.inMu.Unlock()
		return nil
	}
	return s.c.send(&proto.CloseStdin{ID: s.id})
}

func (s *sess) resize(cols, rows int) error {
	if s.kind != proto.KindPTY {
		return fmt.Errorf("%w: resize on an exec session", ErrInvalid)
	}
	if cols < 1 || cols > proto.MaxDim || rows < 1 || rows > proto.MaxDim {
		return fmt.Errorf("%w: size %dx%d", ErrInvalid, cols, rows)
	}
	s.mu.Lock()
	if s.done || s.exitedMsg {
		s.mu.Unlock()
		return ErrNotRunning
	}
	s.mu.Unlock()
	if err := s.c.send(&proto.Resize{ID: s.id, Cols: cols, Rows: rows}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	s.cols, s.rows = cols, rows
	if s.scr != nil {
		s.scr.Resize(cols, rows)
	}
	if s.cast != nil {
		s.cast.Resize(cols, rows)
	}
	s.evalWaitersLocked()
	return nil
}

var errScreenGone = errors.New("session: screen released")

func (s *sess) snapshot() (Snapshot, error) {
	if s.kind != proto.KindPTY {
		return Snapshot{}, fmt.Errorf("%w: snapshot needs a pty session", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.scr == nil {
		return Snapshot{}, errScreenGone
	}
	return toSnapshot(s.scr.Snapshot()), nil
}

// release frees the screen model of an evicted (finished) session.
func (s *sess) release() {
	s.mu.Lock()
	scr := s.scr
	s.scr = nil
	s.mu.Unlock()
	if c, ok := scr.(io.Closer); ok {
		c.Close()
	}
}

// writeMeta atomically rewrites meta.json with the current Info.
func (s *sess) writeMeta() {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if err := writeMetaFile(s.dir, s.info()); err != nil {
		s.m.log.Warn("meta.json write failed", "session", s.id, "err", err)
	}
}

func (s *sess) emitStarted() {
	s.mu.Lock()
	s.emitLocked(OriginDaemon, EvSessionStarted, "", map[string]any{"kind": s.kind, "argv": s.argv, "cols": s.cols, "rows": s.rows})
	s.startedEmit = true
	s.mu.Unlock()
}

// toSnapshot converts a screen snapshot to the public one, hash included.
func toSnapshot(sn screen.Snapshot) Snapshot {
	return Snapshot{Cols: sn.Cols, Rows: sn.Rows, CursorX: sn.CursorX, CursorY: sn.CursorY, Lines: sn.Lines}.WithHash()
}

// subscribeStreamSnapshot takes the screen snapshot and registers the pty
// subscriber under one hold of s.mu. onData feeds the screen and fans out under
// the same lock, so the stream continues exactly after the snapshot.
func (s *sess) subscribeStreamSnapshot(stream string) (*StreamSub, *Snapshot, error) {
	if s.kind != proto.KindPTY || stream != proto.StreamPTY {
		return nil, nil, fmt.Errorf("%w: snapshot subscribe needs stream %q of a pty session", ErrInvalid, proto.StreamPTY)
	}
	sub := &strSub{q: newSubq(s.m.o.SubBuffer, streamMarker, streamWeight)}
	s.mu.Lock()
	var sn *Snapshot
	if s.scr != nil {
		v := toSnapshot(s.scr.Snapshot())
		sn = &v
	}
	if s.done || s.streamEnded[stream] {
		sub.q.close()
	} else {
		if s.strSubs[stream] == nil {
			s.strSubs[stream] = map[*strSub]struct{}{}
		}
		s.strSubs[stream][sub] = struct{}{}
	}
	s.mu.Unlock()
	return s.newStreamSub(stream, sub), sn, nil
}

func (s *sess) newStreamSub(stream string, sub *strSub) *StreamSub {
	return &StreamSub{C: sub.q.ch, Close: func() {
		s.mu.Lock()
		delete(s.strSubs[stream], sub)
		sub.q.close()
		s.mu.Unlock()
	}}
}

func (s *sess) subscribeStream(stream string) (*StreamSub, error) {
	if stream != proto.StreamPTY && stream != proto.StreamStdout && stream != proto.StreamStderr {
		return nil, fmt.Errorf("%w: stream %q", ErrInvalid, stream)
	}
	if !proto.ValidStream(s.kind, stream) {
		return nil, fmt.Errorf("%w: stream %q not in a %s session", ErrInvalid, stream, s.kind)
	}
	sub := &strSub{q: newSubq(s.m.o.SubBuffer, streamMarker, streamWeight)}
	s.mu.Lock()
	if s.done || s.streamEnded[stream] {
		sub.q.close()
	} else {
		if s.strSubs[stream] == nil {
			s.strSubs[stream] = map[*strSub]struct{}{}
		}
		s.strSubs[stream][sub] = struct{}{}
	}
	s.mu.Unlock()
	return s.newStreamSub(stream, sub), nil
}

func (s *sess) subscribeEvents(f EventFilter) (*EventSub, error) {
	sub := &evSub{filter: f, closeCh: make(chan struct{})}
	sub.q = newSubq(s.m.o.SubBuffer, envMarker(s.id, s.m.o.TransportName), envWeight)
	s.mu.Lock()
	var replay []Envelope
	if f.FromSeq >= 1 {
		if !s.rec.Events {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: events were not recorded for session %q", ErrNotRecorded, s.id)
		}
		lines, err := record.Replay(filepath.Join(s.dir, record.EventsFile), f.FromSeq)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		for _, l := range lines {
			var e Envelope
			if json.Unmarshal(l.Raw, &e) != nil || !sub.match(e) {
				continue
			}
			replay = append(replay, e)
		}
	}
	if s.done {
		sub.q.close()
	} else {
		s.evSubs[sub] = struct{}{}
	}
	s.mu.Unlock()

	closeFn := func() {
		s.mu.Lock()
		delete(s.evSubs, sub)
		sub.q.close()
		s.mu.Unlock()
		sub.once.Do(func() { close(sub.closeCh) })
	}
	if len(replay) == 0 {
		return &EventSub{C: sub.q.ch, Close: closeFn}, nil
	}
	out := make(chan Envelope, s.m.o.SubBuffer)
	if !s.m.goTracked(func() {
		defer close(out)
		for _, e := range replay {
			select {
			case out <- e:
			case <-sub.closeCh:
				return
			}
		}
		for e := range sub.q.ch {
			select {
			case out <- e:
			case <-sub.closeCh:
				return
			}
		}
	}) {
		closeFn()
		return nil, ErrClosed
	}
	return &EventSub{C: out, Close: closeFn}, nil
}

// ---- helpers -----------------------------------------------------------------------------

type yamuxStream interface {
	io.ReadWriteCloser
	SetDeadline(time.Time) error
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

var errConnDead = errors.New("session: shim connection is gone")
