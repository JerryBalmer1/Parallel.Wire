package session

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

// Condition names reported in WaitResult.Condition.
const (
	CondText    = "text"
	CondRegex   = "regex"
	CondStable  = "stable"
	CondHashNot = "hash_not"
	CondExited  = "exited"
)

// waiter is one pending session.wait. All fields after res are guarded by the
// owning session's mu.
type waiter struct {
	text    string
	re      *regexp.Regexp
	stable  time.Duration
	hashNot string
	exited  bool
	res     chan WaitResult // buffered 1; written exactly once, by resolveLocked

	resolved bool
	lastHash string      // screen hash the stable timer is counting from
	gen      int         // bumped whenever the stable timer is re-armed
	timer    *time.Timer // stable timer
}

func (w *waiter) needsScreen() bool {
	return w.text != "" || w.re != nil || w.stable > 0 || w.hashNot != ""
}

// parseWait validates the parameters that do not depend on the session.
func parseWait(p WaitParams) (*waiter, time.Duration, error) {
	if p.StableMS < 0 || p.TimeoutMS < 0 {
		return nil, 0, fmt.Errorf("%w: negative stable_ms or timeout_ms", ErrInvalid)
	}
	w := &waiter{text: p.Text, stable: time.Duration(p.StableMS) * time.Millisecond,
		hashNot: p.HashNot, exited: p.Exited, res: make(chan WaitResult, 1)}
	if p.Regex != "" {
		if len(p.Regex) > wire.MaxWaitRegex {
			return nil, 0, fmt.Errorf("%w: regex longer than %d bytes", ErrInvalid, wire.MaxWaitRegex)
		}
		re, err := regexp.Compile(p.Regex)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: regex: %v", ErrInvalid, err)
		}
		w.re = re
	}
	if !w.needsScreen() && !w.exited {
		return nil, 0, fmt.Errorf("%w: wait needs at least one condition", ErrInvalid)
	}
	timeout := time.Duration(p.TimeoutMS) * time.Millisecond
	if p.TimeoutMS == 0 {
		timeout = wire.DefaultWaitTimeout
	}
	if timeout > wire.MaxWaitTimeout {
		return nil, 0, fmt.Errorf("%w: timeout_ms above %d", ErrInvalid, wire.MaxWaitTimeout.Milliseconds())
	}
	return w, timeout, nil
}

// hold reports the first condition that holds against snap (nil for exec),
// "" if none. stableHolds says whether the stable condition holds.
func (w *waiter) hold(snap *Snapshot, text string, stableHolds, exited bool) string {
	if snap != nil {
		if w.text != "" && strings.Contains(text, w.text) {
			return CondText
		}
		if w.re != nil && w.re.MatchString(text) {
			return CondRegex
		}
		if w.hashNot != "" && snap.Hash != w.hashNot {
			return CondHashNot
		}
		if w.stable > 0 && stableHolds {
			return CondStable
		}
	}
	if w.exited && exited {
		return CondExited
	}
	return ""
}

func screenText(sn *Snapshot) string { return strings.Join(sn.Lines, "\n") }

// evalCtx lazily computes the snapshot and screen text once per evaluation.
type evalCtx struct {
	s    *sess
	snap *Snapshot
	text string
	have bool
}

func (e *evalCtx) get() (*Snapshot, string) {
	if !e.have {
		e.have = true
		if e.s.kind == proto.KindPTY && e.s.scr != nil {
			v := toSnapshot(e.s.scr.Snapshot())
			e.snap = &v
			e.text = screenText(&v)
		}
	}
	return e.snap, e.text
}

// armStableLocked (re)starts the stable timer for the current screen state.
func (s *sess) armStableLocked(w *waiter) {
	if w.timer != nil {
		w.timer.Stop()
	}
	w.gen++
	g := w.gen
	w.timer = time.AfterFunc(w.stable, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if w.resolved || w.gen != g {
			return
		}
		ec := &evalCtx{s: s}
		s.resolveLocked(w, ec, CondStable, true)
	})
}

// resolveLocked completes w (once), removes it from the session and delivers
// the result. cond "" with matched false is "the session ended / timed out".
func (s *sess) resolveLocked(w *waiter, ec *evalCtx, cond string, matched bool) {
	if w.resolved {
		return
	}
	w.resolved = true
	if w.timer != nil {
		w.timer.Stop()
	}
	for i, x := range s.waiters {
		if x == w {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			break
		}
	}
	r := WaitResult{Matched: matched, Condition: cond}
	if snap, _ := ec.get(); snap != nil {
		r.Snapshot = snap
	}
	w.res <- r
}

// evalWaitersLocked evaluates every waiter after the screen changed, the
// session was resized or ended. s.mu must be held. It does nothing (no
// snapshot, no regex) when nobody waits. When the session is finished
// (s.done) the waiters that still do not hold end unmatched.
func (s *sess) evalWaitersLocked() {
	if len(s.waiters) == 0 {
		return
	}
	exited := s.done || s.exitedMsg || s.state != StateRunning
	ec := &evalCtx{s: s}
	for _, w := range append([]*waiter(nil), s.waiters...) {
		if w.resolved {
			continue
		}
		var snap *Snapshot
		var text string
		if w.needsScreen() {
			snap, text = ec.get()
		}
		if snap != nil && w.stable > 0 && !s.done && snap.Hash != w.lastHash {
			w.lastHash = snap.Hash // the screen changed: count again from now
			s.armStableLocked(w)
		}
		if c := w.hold(snap, text, false, exited); c != "" {
			s.resolveLocked(w, ec, c, true)
		} else if s.done {
			s.resolveLocked(w, ec, "", false)
		}
	}
}

// wait registers w, evaluates it at once and blocks until it resolves.
func (s *sess) wait(ctx context.Context, w *waiter, timeout time.Duration) (WaitResult, error) {
	s.mu.Lock()
	if s.kind == proto.KindPTY && s.scr == nil {
		s.mu.Unlock()
		return WaitResult{}, errScreenGone
	}
	if w.stable > 0 {
		if snap, _ := (&evalCtx{s: s}).get(); snap != nil {
			w.lastHash = snap.Hash
		}
		if !s.done {
			s.armStableLocked(w)
		}
	}
	s.waiters = append(s.waiters, w)
	s.evalWaitersLocked()
	s.mu.Unlock()

	t := time.NewTimer(timeout)
	defer t.Stop()
	var cause error
	timedOut := false
	select {
	case r := <-w.res:
		return r, nil
	case <-t.C:
		timedOut = true
	case <-ctx.Done():
		cause = ctx.Err()
	case <-s.m.ctx.Done():
		cause = ErrClosed
	}
	// Leave: remove the waiter unless it resolved in the meantime.
	s.mu.Lock()
	if w.resolved {
		s.mu.Unlock()
		return <-w.res, nil
	}
	w.resolved = true
	if w.timer != nil {
		w.timer.Stop()
	}
	for i, x := range s.waiters {
		if x == w {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			break
		}
	}
	var snap *Snapshot
	if timedOut {
		snap, _ = (&evalCtx{s: s}).get()
	}
	s.mu.Unlock()
	if cause != nil {
		return WaitResult{}, cause
	}
	return WaitResult{TimedOut: true, Snapshot: snap}, nil
}

// Wait implements Service.
func (m *Manager) Wait(ctx context.Context, p WaitParams) (WaitResult, error) {
	w, timeout, err := parseWait(p)
	if err != nil {
		return WaitResult{}, err
	}
	m.cmu.Lock()
	closed := m.closed
	m.cmu.Unlock()
	if closed {
		return WaitResult{}, ErrClosed
	}
	if s, err := m.get(p.Session); err == nil {
		if s.kind != proto.KindPTY && w.needsScreen() {
			return WaitResult{}, fmt.Errorf("%w: text, regex, stable_ms and hash_not need a pty session", ErrInvalid)
		}
		r, err := s.wait(ctx, w, timeout)
		if !errors.Is(err, errScreenGone) {
			return r, err
		}
	}
	// Not in memory (never was, or evicted): a finished session on disk.
	in, err := m.diskInfo(p.Session)
	if err != nil {
		return WaitResult{}, err
	}
	var snap *Snapshot
	var text string
	if in.Kind != proto.KindPTY {
		if w.needsScreen() {
			return WaitResult{}, fmt.Errorf("%w: text, regex, stable_ms and hash_not need a pty session", ErrInvalid)
		}
	} else {
		sn, err := m.snapshotOnDisk(in)
		if err != nil {
			return WaitResult{}, err
		}
		snap, text = &sn, screenText(&sn)
	}
	// A finished session never changes again: stable holds, exited holds.
	if c := w.hold(snap, text, true, true); c != "" {
		return WaitResult{Matched: true, Condition: c, Snapshot: snap}, nil
	}
	return WaitResult{Snapshot: snap}, nil
}

// snapshotOnDisk rebuilds the screen of a finished pty session from pty.cast.
func (m *Manager) snapshotOnDisk(in Info) (Snapshot, error) {
	if in.Record != nil && !in.Record.Output {
		return Snapshot{}, fmt.Errorf("%w: output of session %q was not recorded", ErrNotRecorded, in.ID)
	}
	return snapshotFromCast(filepath.Join(record.SessionDir(m.o.StateDir, in.ID), record.CastFile))
}
