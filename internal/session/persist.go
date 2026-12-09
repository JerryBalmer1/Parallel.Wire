package session

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
	"github.com/jerrybalmer1/parallel.wire/internal/screen"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// MetaFile is the per-session Info JSON under <state>/sessions/<id>/.
const MetaFile = "meta.json"

const (
	defaultMaxFinished = 256
	defaultFinishedTTL = 10 * time.Minute
)

// writeMetaFile atomically (temp file in the same dir, fsync, rename) writes
// the Info JSON to <dir>/meta.json.
func writeMetaFile(dir string, in Info) error {
	if err := mkdirPrivate(dir); err != nil {
		return err
	}
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".meta-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, MetaFile)); err != nil {
		return err
	}
	ok = true
	if d, err := os.Open(dir); err == nil { // best effort: persist the rename
		d.Sync()
		d.Close()
	}
	return nil
}

func readMetaFile(dir string) (Info, error) {
	b, err := os.ReadFile(filepath.Join(dir, MetaFile))
	if err != nil {
		return Info{}, err
	}
	var in Info
	if err := json.Unmarshal(b, &in); err != nil {
		return Info{}, err
	}
	if in.ID == "" || in.State == "" {
		return Info{}, errors.New("meta.json: missing id or state")
	}
	if in.Record == nil { // written by an older daemon: the defaults applied
		d := wire.DefaultRecorded()
		in.Record = &d
	}
	return in, nil
}

// diskInfo reads the Info of a session that is not (or no longer) in memory.
func (m *Manager) diskInfo(id string) (Info, error) {
	if !proto.ValidID(id) {
		return Info{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	in, err := readMetaFile(record.SessionDir(m.o.StateDir, id))
	if err != nil {
		return Info{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	if in.ID != id {
		return Info{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	return in, nil
}

// lookup finds a session in memory for an operation that needs it running. A
// session that exists only on disk is finished: ErrNotRunning; unknown: ErrNotFound.
func (m *Manager) lookup(id string) (*sess, error) {
	s, err := m.get(id)
	if err == nil {
		return s, nil
	}
	if _, derr := m.diskInfo(id); derr == nil {
		return nil, fmt.Errorf("%w: %q (finished)", ErrNotRunning, id)
	}
	return nil, err
}

func sortInfos(out []Info) {
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Started.Equal(out[j].Started) {
			return out[i].Started.After(out[j].Started)
		}
		return out[i].ID < out[j].ID
	})
}

// ---- eviction -------------------------------------------------------------------

type finishedRec struct {
	s  *sess
	at time.Time
}

// noteFinished records a finalized session and evicts old ones.
func (m *Manager) noteFinished(s *sess) {
	m.mu.Lock()
	m.fin = append(m.fin, finishedRec{s: s, at: time.Now()})
	m.mu.Unlock()
	m.sweep()
}

// sweep evicts finished sessions beyond MaxFinished or older than FinishedTTL
// (whichever applies first); running sessions are never in the list.
func (m *Manager) sweep() {
	var gone []*sess
	m.mu.Lock()
	now := time.Now()
	maxF, ttl := m.o.MaxFinished, m.o.FinishedTTL
	for len(m.fin) > 0 {
		f := m.fin[0]
		if !((maxF > 0 && len(m.fin) > maxF) || (ttl > 0 && now.Sub(f.at) >= ttl)) {
			break
		}
		m.fin[0] = finishedRec{}
		m.fin = m.fin[1:]
		if m.sessions[f.s.id] == f.s {
			delete(m.sessions, f.s.id)
		}
		gone = append(gone, f.s)
	}
	if len(m.fin) == 0 {
		m.fin = nil
	}
	if ttl > 0 && len(m.fin) > 0 && !m.sweepOff {
		d := m.fin[0].at.Add(ttl).Sub(now)
		if d < time.Millisecond {
			d = time.Millisecond
		}
		if m.sweepTimer == nil {
			m.sweepTimer = time.AfterFunc(d, m.sweep)
		} else {
			m.sweepTimer.Reset(d)
		}
	}
	m.mu.Unlock()
	for _, s := range gone {
		s.release()
	}
}

// ---- startup recovery ----------------------------------------------------------

// recoverSessions closes out sessions a previous daemon left in state running:
// session.killed{reason:daemon_restart} is appended to events.ndjson with the
// next seq, meta.json is rewritten as killed. Corrupt/missing meta is skipped.
func (m *Manager) recoverSessions() {
	root := filepath.Join(m.o.StateDir, "sessions")
	ents, err := os.ReadDir(root)
	if err != nil {
		m.log.Warn("scan sessions failed", "err", err)
		return
	}
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(root, e.Name())
		in, err := readMetaFile(dir)
		if err != nil {
			m.log.Warn("skipping session with unreadable meta.json", "dir", dir, "err", err)
			continue
		}
		if in.State != StateRunning {
			continue
		}
		if err := closeOut(dir, in); err != nil {
			m.log.Warn("closing out session from previous run failed", "session", in.ID, "err", err)
			continue
		}
		m.log.Info("session closed out after daemon restart", "session", in.ID)
	}
}

func closeOut(dir string, in Info) error {
	if in.Record != nil && !in.Record.Events {
		// Events were never recorded for this session: do not create
		// events.ndjson. meta.json is still rewritten as killed; the
		// session.killed{daemon_restart} envelope is simply not persisted.
		in.State = StateKilled
		in.Ended = time.Now().UTC()
		return writeMetaFile(dir, in)
	}
	path := filepath.Join(dir, record.EventsFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) // no O_APPEND: Windows cannot truncate such a handle
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	keep := bytes.LastIndexByte(b, '\n') + 1
	if keep != len(b) { // partial last line: drop it so the next line starts cleanly
		if err := f.Truncate(int64(keep)); err != nil {
			return err
		}
		b = b[:keep]
	}
	if _, err := f.Seek(int64(len(b)), io.SeekStart); err != nil {
		return err
	}
	var last uint64
	for _, l := range bytes.Split(b, []byte{'\n'}) {
		var probe struct {
			Seq uint64 `json:"seq"`
		}
		if json.Unmarshal(l, &probe) == nil && probe.Seq > last {
			last = probe.Seq
		}
	}
	now := time.Now().UTC()
	data, _ := json.Marshal(map[string]any{"reason": KillDaemonRestart})
	line, err := json.Marshal(Envelope{Seq: last + 1, TS: now, Session: in.ID, Transport: in.Transport,
		Origin: OriginDaemon, Type: EvSessionKilled, Data: data})
	if err != nil {
		return err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	in.State = StateKilled
	in.Ended = now
	return writeMetaFile(dir, in)
}

// ---- snapshot from the recording ---------------------------------------------------

// snapshotFromCast rebuilds a pty screen by replaying pty.cast through a fresh
// screen model: "o" data and "r" resize records in order, starting at the
// header size.
func snapshotFromCast(path string) (Snapshot, error) {
	f, err := os.Open(path)
	if err != nil {
		return Snapshot{}, fmt.Errorf("%w: %v", ErrNotFound, err)
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64<<10)
	hl, err := r.ReadBytes('\n')
	if err != nil {
		return Snapshot{}, fmt.Errorf("session: pty.cast header: %w", err)
	}
	var hdr struct {
		Width  int `json:"width"`
		Height int `json:"height"`
	}
	if err := json.Unmarshal(hl, &hdr); err != nil || hdr.Width < 1 || hdr.Height < 1 {
		return Snapshot{}, fmt.Errorf("session: bad pty.cast header")
	}
	scr := screen.New(hdr.Width, hdr.Height)
	defer func() {
		if c, ok := scr.(io.Closer); ok {
			c.Close()
		}
	}()
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			break // EOF; an unterminated tail is dropped
		}
		var ev []json.RawMessage
		if json.Unmarshal(line, &ev) != nil || len(ev) != 3 {
			continue
		}
		var kind, data string
		if json.Unmarshal(ev[1], &kind) != nil || json.Unmarshal(ev[2], &data) != nil {
			continue
		}
		switch kind {
		case "o":
			scr.Write([]byte(data))
		case "r":
			var c, rw int
			if _, err := fmt.Sscanf(data, "%dx%d", &c, &rw); err == nil {
				scr.Resize(c, rw)
			}
		}
	}
	return toSnapshot(scr.Snapshot()), nil
}
