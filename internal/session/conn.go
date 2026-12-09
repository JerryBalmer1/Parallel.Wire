package session

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

const writeTimeout = 10 * time.Second

// conn is one shim connection (yamux client) carrying many sessions.
type conn struct {
	m   *Manager
	rwc io.ReadWriteCloser
	ys  *yamux.Session
	ctl *yamux.Stream

	wmu sync.Mutex // serializes control writes

	mu       sync.Mutex
	dead     bool
	sessions map[string]*sess
	forced   map[string]struct{} // sessions finished locally; a late exited is tolerated once
	wg       sync.WaitGroup
}

func isViolation(err error) bool {
	for _, e := range []error{proto.ErrFrameTooLarge, proto.ErrEmptyFrame, proto.ErrUnknownType, proto.ErrInvalid, proto.ErrVersion} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

func (c *conn) isDead() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dead
}

// send writes one control message (serialized, with a write deadline).
// An I/O failure kills the connection; a validation failure does not.
func (c *conn) send(msg any) error {
	b, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	c.wmu.Lock()
	if c.isDead() {
		c.wmu.Unlock()
		return errConnDead
	}
	c.ctl.SetWriteDeadline(time.Now().Add(writeTimeout))
	err = proto.WriteFrame(c.ctl, b)
	c.wmu.Unlock()
	if err != nil {
		c.shutdown(false, "control write failed: "+err.Error())
		return fmt.Errorf("%w: %v", errConnDead, err)
	}
	return nil
}

// register adds a session; fails if the connection is dead or full.
func (c *conn) register(s *sess) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead {
		return errConnDead
	}
	if 1+(len(c.sessions)+1)*proto.MaxStreamsPerSession > proto.MaxConnStreams {
		return fmt.Errorf("%w: too many sessions on this shim connection", ErrLimit)
	}
	c.sessions[s.id] = s
	return nil
}

func (c *conn) remove(s *sess) {
	c.mu.Lock()
	if c.sessions[s.id] == s {
		delete(c.sessions, s.id)
	}
	c.mu.Unlock()
}

func (c *conn) lookup(id string) *sess {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[id]
}

func (c *conn) noteForced(id string) {
	c.mu.Lock()
	if len(c.forced) < 4096 {
		c.forced[id] = struct{}{}
	}
	c.mu.Unlock()
}

func (c *conn) takeForced(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.forced[id]
	delete(c.forced, id)
	return ok
}

// shutdown tears the connection down exactly once. violation records
// protocol.violation in daemon.ndjson and in every session on the connection.
// Sessions still running are ended by the daemon with session.killed reason
// protocol_violation (violation) or connection_lost.
func (c *conn) shutdown(violation bool, reason string) {
	kr := KillConnectionLost
	if violation {
		kr = KillProtocolViolation
	}
	c.shutdownAs(kr, violation, reason)
}

func (c *conn) shutdownAs(killReason string, violation bool, reason string) {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return
	}
	c.dead = true
	sessions := make([]*sess, 0, len(c.sessions))
	ids := make([]string, 0, len(c.sessions))
	for _, s := range c.sessions {
		sessions = append(sessions, s)
		ids = append(ids, s.id)
	}
	c.mu.Unlock()
	c.m.dropConn(c)
	if violation {
		c.m.log.Warn("protocol violation", "reason", reason, "sessions", ids)
		c.m.daemonEvent(EvProtocolViolation, map[string]any{"reason": reason, "sessions": ids})
		for _, s := range sessions {
			s.emitDaemon(EvProtocolViolation, map[string]any{"reason": reason})
		}
	} else {
		c.m.log.Info("shim connection closed", "reason", reason)
	}
	for _, s := range sessions {
		s.abort(killReason, reason)
	}
	if c.ys != nil {
		c.ys.Close()
	}
	c.rwc.Close()
}

// acceptLoop: the daemon is the only side allowed to open streams.
func (c *conn) acceptLoop() {
	defer c.wg.Done()
	for {
		st, err := c.ys.AcceptStream()
		if err != nil {
			c.shutdown(false, "connection closed")
			return
		}
		st.Close()
		c.shutdown(true, "shim opened a stream")
		return
	}
}

// controlLoop routes control messages from the shim.
func (c *conn) controlLoop() {
	defer c.wg.Done()
	for {
		msg, err := proto.ReadMsg(c.ctl)
		if err != nil {
			if isViolation(err) {
				c.shutdown(true, "invalid control frame: "+err.Error())
			} else {
				c.shutdown(false, "control stream closed: "+err.Error())
			}
			return
		}
		if !c.route(msg) {
			return
		}
	}
}

func (c *conn) route(msg any) bool {
	switch m := msg.(type) {
	case *proto.Spawned:
		s := c.lookup(m.ID)
		if s == nil {
			c.shutdown(true, "spawned for unknown session "+m.ID)
			return false
		}
		s.mu.Lock()
		dup := s.spawned
		s.spawned = true
		s.mu.Unlock()
		if dup {
			c.shutdown(true, "duplicate spawned for session "+m.ID)
			return false
		}
		select {
		case s.spawnCh <- nil:
		default:
		}
	case *proto.Exited:
		s := c.lookup(m.ID)
		if s == nil {
			if c.takeForced(m.ID) {
				return true
			}
			c.shutdown(true, "exited for unknown or finished session "+m.ID)
			return false
		}
		s.mu.Lock()
		bad := !s.spawned || s.exitedMsg
		if !bad {
			s.exitedMsg = true
			code := m.Code
			s.exitCode = &code
			s.signal = m.Signal
			s.evalWaitersLocked()
		}
		s.mu.Unlock()
		if bad {
			c.shutdown(true, "unexpected exited for session "+m.ID)
			return false
		}
		s.beginDrain()
		close(s.exitedCh)
	case *proto.Error:
		if m.ID == "" {
			c.shutdown(false, "shim error: "+m.Message)
			return false
		}
		s := c.lookup(m.ID)
		if s == nil {
			c.shutdown(true, "error for unknown session "+m.ID)
			return false
		}
		s.mu.Lock()
		spawned := s.spawned
		s.mu.Unlock()
		if !spawned {
			select {
			case s.spawnCh <- fmt.Errorf("shim: %s", m.Message):
			default:
			}
		} else {
			s.abort(KillConnectionLost, "shim error: "+m.Message)
		}
	default:
		c.shutdown(true, fmt.Sprintf("disallowed control message %T from shim", msg))
		return false
	}
	return true
}
