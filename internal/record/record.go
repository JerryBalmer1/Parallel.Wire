// Package record persists session output: an asciicast v2 file for pty
// sessions, raw stream logs with a timing index for exec sessions, and the
// append-only event log. Every write goes straight to the OS (no user-space
// buffering) so a crash loses nothing that was reported as written.
//
// record does not import package session; callers pass json-marshalable values.
package record

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"
)

// File names under <state>/sessions/<id>/.
const (
	CastFile   = "pty.cast"
	StdoutFile = "stdout.log"
	StderrFile = "stderr.log"
	StdinFile  = "stdin.log"
	EventsFile = "events.ndjson"
	IdxSuffix  = ".idx"
	IdxRecSize = 16
)

// SessionDir returns <stateDir>/sessions/<id>.
func SessionDir(stateDir, id string) string {
	return filepath.Join(stateDir, "sessions", id)
}

func openAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
}

// ---- asciicast v2 ------------------------------------------------------------

// Cast writes an asciicast v2 file. Safe for concurrent use.
type Cast struct {
	mu       sync.Mutex
	f        *os.File
	start    time.Time
	last     float64
	pendingO []byte // incomplete trailing UTF-8 sequence of output
	pendingI []byte // same for input
	output   bool   // record "o" events
	closed   bool
}

// NewCast creates the file and writes the header. env may be nil. Output
// events are recorded.
func NewCast(path string, cols, rows int, env map[string]string, start time.Time) (*Cast, error) {
	return NewCastOpts(path, cols, rows, env, start, true)
}

// NewCastOpts is NewCast with a switch for output events: with output false,
// Output is a no-op (the cast then holds only "i" and "r" events).
func NewCastOpts(path string, cols, rows int, env map[string]string, start time.Time, output bool) (*Cast, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	hdr := map[string]any{
		"version":   2,
		"width":     cols,
		"height":    rows,
		"timestamp": start.Unix(),
	}
	if len(env) > 0 {
		hdr["env"] = env
	}
	b, err := json.Marshal(hdr)
	if err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return nil, err
	}
	return &Cast{f: f, start: start, output: output}, nil
}

func (c *Cast) now() float64 {
	t := time.Since(c.start).Seconds()
	if t < c.last {
		t = c.last
	}
	c.last = t
	return t
}

func (c *Cast) line(kind string, data string) error {
	d, _ := json.Marshal(data) // invalid UTF-8 becomes U+FFFD
	line := fmt.Sprintf("[%.6f,%q,%s]\n", c.now(), kind, d)
	_, err := c.f.WriteString(line)
	return err
}

// write records p as events of the given kind, holding back an incomplete
// trailing multibyte sequence in *pending. c.mu must be held.
func (c *Cast) write(kind string, pending *[]byte, p []byte) error {
	if c.closed {
		return os.ErrClosed
	}
	buf := p
	if len(*pending) > 0 {
		buf = append(append([]byte(nil), *pending...), p...)
		*pending = nil
	}
	// Hold back an incomplete rune at the end (at most 3 bytes).
	cut := len(buf)
	for i := 1; i <= utf8.UTFMax-1 && i <= len(buf); i++ {
		b := buf[len(buf)-i]
		if utf8.RuneStart(b) {
			if !utf8.FullRune(buf[len(buf)-i:]) {
				cut = len(buf) - i
			}
			break
		}
	}
	if cut < len(buf) {
		*pending = append([]byte(nil), buf[cut:]...)
		buf = buf[:cut]
	}
	if len(buf) == 0 {
		return nil
	}
	return c.line(kind, string(buf))
}

// Output records pty output ("o"). Incomplete trailing multibyte sequences are
// held back until the next call (or Close) so every event is valid UTF-8. It
// does nothing if the cast was created without output.
func (c *Cast) Output(p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.output {
		return nil
	}
	return c.write("o", &c.pendingO, p)
}

// Input records pty input ("i"), with the same UTF-8 handling as Output.
func (c *Cast) Input(p []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.write("i", &c.pendingI, p)
}

// Resize records a resize event.
func (c *Cast) Resize(cols, rows int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return os.ErrClosed
	}
	return c.line("r", fmt.Sprintf("%dx%d", cols, rows))
}

// Close flushes any held-back bytes (as U+FFFD) and closes the file.
func (c *Cast) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var err error
	if len(c.pendingO) > 0 {
		err = c.line("o", string(c.pendingO))
		c.pendingO = nil
	}
	if len(c.pendingI) > 0 {
		if lerr := c.line("i", string(c.pendingI)); err == nil {
			err = lerr
		}
		c.pendingI = nil
	}
	if cerr := c.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// ---- raw stream log + index ----------------------------------------------------

// StreamLog appends raw bytes to <path> and a 16-byte big-endian index record
// {unix-nano uint64, offset uint64} per chunk to <path>.idx.
type StreamLog struct {
	mu     sync.Mutex
	f, idx *os.File
	off    uint64
	closed bool
}

// NewStreamLog opens (creating) path and path+".idx".
func NewStreamLog(path string) (*StreamLog, error) {
	f, err := openAppend(path)
	if err != nil {
		return nil, err
	}
	idx, err := openAppend(path + IdxSuffix)
	if err != nil {
		f.Close()
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		idx.Close()
		return nil, err
	}
	return &StreamLog{f: f, idx: idx, off: uint64(st.Size())}, nil
}

// Write appends one chunk and its index record.
func (s *StreamLog) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, os.ErrClosed
	}
	var rec [IdxRecSize]byte
	binary.BigEndian.PutUint64(rec[0:], uint64(time.Now().UnixNano()))
	binary.BigEndian.PutUint64(rec[8:], s.off)
	n, err := s.f.Write(p)
	s.off += uint64(n)
	if n > 0 {
		if _, ierr := s.idx.Write(rec[:]); ierr != nil && err == nil {
			err = ierr
		}
	}
	return n, err
}

// Close closes both files.
func (s *StreamLog) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.f.Close(), s.idx.Close())
}

// IdxEntry is one decoded index record.
type IdxEntry struct {
	TimeNano uint64
	Offset   uint64
}

// ReadIdx decodes an index file.
func ReadIdx(path string) ([]IdxEntry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []IdxEntry
	for len(b) >= IdxRecSize {
		out = append(out, IdxEntry{binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[8:])})
		b = b[IdxRecSize:]
	}
	return out, nil
}

// ---- event log -------------------------------------------------------------------

// EventLog is the append-only events.ndjson. Safe for concurrent use.
type EventLog struct {
	mu     sync.Mutex
	f      *os.File
	closed bool
}

// NewEventLog opens (creating) path for appending.
func NewEventLog(path string) (*EventLog, error) {
	f, err := openAppend(path)
	if err != nil {
		return nil, err
	}
	return &EventLog{f: f}, nil
}

// Append marshals v and writes it as one line.
func (l *EventLog) Append(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return os.ErrClosed
	}
	_, err = l.f.Write(b)
	return err
}

// Close closes the file.
func (l *EventLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.f.Close()
}

// Line is one replayed event line.
type Line struct {
	Seq uint64
	Raw json.RawMessage
}

// Replay reads path and returns all complete lines whose "seq" is >= fromSeq,
// in file order. A missing file yields no lines. Unterminated trailing data and
// lines that do not parse are skipped. Lines without a positive seq (e.g.
// daemon.ndjson style) are returned with Seq 0 only when fromSeq is 0.
func Replay(path string, fromSeq uint64) ([]Line, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Line
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			if err == io.EOF {
				return out, nil // drop unterminated tail
			}
			return out, err
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var probe struct {
			Seq uint64 `json:"seq"`
		}
		if json.Unmarshal(line, &probe) != nil {
			continue
		}
		if probe.Seq >= fromSeq {
			out = append(out, Line{Seq: probe.Seq, Raw: append(json.RawMessage(nil), line...)})
		}
	}
}
