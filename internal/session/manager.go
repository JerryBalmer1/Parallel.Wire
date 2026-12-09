package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/record"
	"github.com/jerrybalmer1/parallel.wire/internal/transport"
)

// Options configures a Manager.
type Options struct {
	StateDir      string
	Transport     transport.Transport
	TransportName string // "local", "podman", ... stamped into envelopes
	Logger        *slog.Logger
	MaxSessions   int           // running sessions; default 256
	SubBuffer     int           // per-subscriber buffer in items; default 256
	KillGrace     time.Duration // default 5s
	ExitDrain     time.Duration // default 5s
}

// Manager implements Service on top of one lazily started shim connection.
type Manager struct {
	o   Options
	log *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// timeouts (overridable in tests)
	helloTimeout time.Duration
	spawnTimeout time.Duration

	connMu sync.Mutex // serializes connection start
	cmu    sync.Mutex // guards conn and closed
	conn   *conn
	closed bool

	mu       sync.Mutex // guards sessions
	sessions map[string]*sess
	active   atomic.Int64

	daemonLog *record.EventLog
	daemonSeq atomic.Uint64
}

var _ Service = (*Manager)(nil)

// NewManager validates o, fills defaults and prepares the state directory.
func NewManager(o Options) (*Manager, error) {
	if o.Transport == nil {
		return nil, fmt.Errorf("%w: nil Transport", ErrInvalid)
	}
	if o.StateDir == "" {
		return nil, fmt.Errorf("%w: empty StateDir", ErrInvalid)
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.MaxSessions <= 0 {
		o.MaxSessions = 256
	}
	if o.SubBuffer <= 0 {
		o.SubBuffer = 256
	}
	if o.KillGrace <= 0 {
		o.KillGrace = 5 * time.Second
	}
	if o.ExitDrain <= 0 {
		o.ExitDrain = 5 * time.Second
	}
	if err := mkdirPrivate(filepath.Join(o.StateDir, "sessions")); err != nil {
		return nil, err
	}
	dl, err := record.NewEventLog(filepath.Join(o.StateDir, "daemon.ndjson"))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{o: o, log: o.Logger, ctx: ctx, cancel: cancel, helloTimeout: 10 * time.Second,
		spawnTimeout: 10 * time.Second, sessions: map[string]*sess{}, daemonLog: dl}, nil
}

func mkdirPrivate(p string) error { return os.MkdirAll(p, 0o700) }

// goTracked runs f in a goroutine the Manager waits for on Close. It reports
// false if the Manager is closed.
func (m *Manager) goTracked(f func()) bool {
	m.cmu.Lock()
	if m.closed {
		m.cmu.Unlock()
		return false
	}
	m.wg.Add(1)
	m.cmu.Unlock()
	go func() { defer m.wg.Done(); f() }()
	return true
}

// daemonEvent appends a connection-level envelope to daemon.ndjson.
func (m *Manager) daemonEvent(typ string, data any) {
	raw, _ := json.Marshal(data)
	env := Envelope{Seq: m.daemonSeq.Add(1), TS: time.Now().UTC(), Transport: m.o.TransportName,
		Origin: OriginDaemon, Type: typ, Data: raw}
	if err := m.daemonLog.Append(env); err != nil {
		m.log.Warn("daemon log append failed", "err", err)
	}
}

func (m *Manager) dropConn(c *conn) {
	m.cmu.Lock()
	if m.conn == c {
		m.conn = nil
	}
	m.cmu.Unlock()
}

// getConn returns the live shim connection, starting one if needed.
func (m *Manager) getConn(ctx context.Context) (*conn, error) {
	m.connMu.Lock()
	defer m.connMu.Unlock()
	m.cmu.Lock()
	if m.closed {
		m.cmu.Unlock()
		return nil, ErrClosed
	}
	if c := m.conn; c != nil && !c.isDead() {
		m.cmu.Unlock()
		return c, nil
	}
	m.wg.Add(1)
	m.cmu.Unlock()

	type res struct {
		c   *conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		defer m.wg.Done()
		c, err := m.startConn()
		ch <- res{c, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		m.cmu.Lock()
		if m.closed {
			m.cmu.Unlock()
			r.c.shutdown(false, "manager closed")
			return nil, ErrClosed
		}
		m.conn = r.c
		m.cmu.Unlock()
		return r.c, nil
	case <-ctx.Done():
		go func() {
			if r := <-ch; r.c != nil {
				r.c.shutdown(false, "create cancelled during shim start")
			}
		}()
		return nil, ctx.Err()
	}
}

func (m *Manager) startConn() (*conn, error) {
	rwc, err := m.o.Transport.Start(m.ctx)
	if err != nil {
		return nil, fmt.Errorf("session: start shim: %w", err)
	}
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	ys, err := yamux.Client(rwc, cfg)
	if err != nil {
		rwc.Close()
		return nil, fmt.Errorf("session: yamux: %w", err)
	}
	c := &conn{m: m, rwc: rwc, ys: ys, sessions: map[string]*sess{}, forced: map[string]struct{}{}}
	// Only the daemon opens streams: watch for inbound ones from the start.
	c.wg.Add(2) // acceptLoop, controlLoop
	m.wg.Add(1)
	go func() { defer m.wg.Done(); c.wg.Wait() }()
	go c.acceptLoop()
	fail := func(err error) (*conn, error) {
		c.wg.Done() // control loop never started
		c.shutdown(isViolation(err), "handshake: "+err.Error())
		return nil, fmt.Errorf("session: shim handshake: %w", err)
	}
	ctl, err := ys.OpenStream()
	if err != nil {
		return fail(err)
	}
	c.ctl = ctl
	ctl.SetDeadline(time.Now().Add(m.helloTimeout))
	if err := proto.WriteMsg(ctl, &proto.Hello{ProtoVersion: proto.Version}); err != nil {
		return fail(err)
	}
	msg, err := proto.ReadMsg(ctl)
	if err != nil {
		return fail(err)
	}
	if _, ok := msg.(*proto.Hello); !ok {
		return fail(fmt.Errorf("%w: expected hello, got %T", proto.ErrInvalid, msg))
	}
	ctl.SetDeadline(time.Time{})
	go c.controlLoop()
	return c, nil
}

func randomID() string {
	var b [4]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Create implements Service.
func (m *Manager) Create(ctx context.Context, p CreateParams) (Info, error) {
	if p.Kind == "" {
		return Info{}, fmt.Errorf("%w: kind required", ErrInvalid)
	}
	genID := p.ID == ""
	if genID {
		p.ID = randomID()
	}
	spawn := &proto.Spawn{ID: p.ID, Kind: p.Kind, Argv: p.Argv, Env: p.Env, Cwd: p.Cwd, Cols: p.Cols, Rows: p.Rows}
	if _, err := proto.Marshal(spawn); err != nil {
		return Info{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if int(m.active.Load()) >= m.o.MaxSessions {
		return Info{}, fmt.Errorf("%w: %d running sessions", ErrLimit, m.o.MaxSessions)
	}
	c, err := m.getConn(ctx)
	if err != nil {
		return Info{}, err
	}
	s := newSess(m, c, p.ID, p)
	for attempt := 0; ; attempt++ {
		err = m.register(s)
		if err == nil || !genID || attempt >= 5 || !errors.Is(err, errExists) {
			break
		}
		s.id = randomID()
		s.dir = record.SessionDir(m.o.StateDir, s.id)
		spawn.ID = s.id
	}
	if err != nil {
		return Info{}, err
	}
	m.active.Add(1)
	if err := c.register(s); err != nil {
		s.fail("register: " + err.Error())
		return Info{}, err
	}
	if err := s.openRecordings(); err != nil {
		s.fail("recording: " + err.Error())
		return Info{}, fmt.Errorf("session: open recordings: %w", err)
	}
	if err := c.send(spawn); err != nil {
		s.fail("spawn: " + err.Error())
		return Info{}, err
	}
	t := time.NewTimer(m.spawnTimeout)
	defer t.Stop()
	select {
	case err := <-s.spawnCh:
		if err != nil {
			s.fail("spawn failed: " + err.Error())
			return Info{}, fmt.Errorf("session: %w", err)
		}
	case <-t.C:
		c.send(&proto.Signal{ID: s.id, Sig: "KILL"})
		c.noteForced(s.id)
		s.fail("spawn timeout")
		return Info{}, errors.New("session: shim did not acknowledge spawn")
	case <-ctx.Done():
		c.send(&proto.Signal{ID: s.id, Sig: "KILL"})
		c.noteForced(s.id)
		s.fail("create cancelled")
		return Info{}, ctx.Err()
	case <-s.abortCh:
		s.fail("aborted during spawn")
		return Info{}, errors.New("session: shim connection failed during spawn")
	}
	s.emitDaemon(EvSessionStarted, map[string]any{"kind": s.kind, "argv": s.argv, "cols": s.cols, "rows": s.rows})
	if err := s.openStreams(c); err != nil {
		c.send(&proto.Signal{ID: s.id, Sig: "KILL"})
		c.noteForced(s.id)
		s.fail("open streams: " + err.Error())
		return Info{}, err
	}
	go s.run()
	return s.info(), nil
}

var errExists = errors.New("session: id exists")

// register adds s to the manager's table, refusing duplicate ids (in memory or
// on disk).
func (m *Manager) register(s *sess) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sessions[s.id]; ok {
		return fmt.Errorf("%w: session %q: %w", ErrInvalid, s.id, errExists)
	}
	if _, err := os.Stat(s.dir); err == nil {
		return fmt.Errorf("%w: session %q: %w", ErrInvalid, s.id, errExists)
	}
	m.sessions[s.id] = s
	return nil
}

// fail records a local kill decision for a session that never fully started.
func (s *sess) fail(reason string) {
	s.abort(reason)
	s.finalize()
}

// openStreams opens and binds every stream of the session, then starts readers.
func (s *sess) openStreams(c *conn) error {
	for _, name := range proto.StreamsFor(s.kind) {
		if err := c.send(&proto.Open{ID: s.id, Stream: name}); err != nil {
			return err
		}
		st, err := c.ys.OpenStream()
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.streams[name] = st
		s.mu.Unlock()
		st.SetWriteDeadline(time.Now().Add(writeTimeout))
		if err := proto.WriteHeader(st, proto.StreamHeader{ID: s.id, Stream: name}); err != nil {
			return err
		}
		st.SetWriteDeadline(time.Time{})
	}
	for name, st := range s.streams {
		switch name {
		case proto.StreamStdin:
		case proto.StreamEvents:
			s.readersWG.Add(1)
			go s.readEvents(st)
		default:
			s.readersWG.Add(1)
			go s.readOutput(name, st)
		}
	}
	return nil
}

// ---- Service ---------------------------------------------------------------------------

func (m *Manager) get(id string) (*sess, error) {
	m.mu.Lock()
	s := m.sessions[id]
	m.mu.Unlock()
	if s == nil {
		return nil, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	return s, nil
}

// List implements Service.
func (m *Manager) List() []Info {
	m.mu.Lock()
	all := make([]*sess, 0, len(m.sessions))
	for _, s := range m.sessions {
		all = append(all, s)
	}
	m.mu.Unlock()
	out := make([]Info, 0, len(all))
	for _, s := range all {
		out = append(out, s.info())
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Started.Equal(out[j].Started) {
			return out[i].Started.Before(out[j].Started)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Get implements Service.
func (m *Manager) Get(id string) (Info, error) {
	s, err := m.get(id)
	if err != nil {
		return Info{}, err
	}
	return s.info(), nil
}

// Kill implements Service.
func (m *Manager) Kill(id, sig string) error {
	s, err := m.get(id)
	if err != nil {
		return err
	}
	return s.kill(sig)
}

// Input implements Service.
func (m *Manager) Input(id string, data []byte) error {
	s, err := m.get(id)
	if err != nil {
		return err
	}
	return s.input(data)
}

// CloseStdin implements Service.
func (m *Manager) CloseStdin(id string) error {
	s, err := m.get(id)
	if err != nil {
		return err
	}
	return s.closeStdin()
}

// Resize implements Service.
func (m *Manager) Resize(id string, cols, rows int) error {
	s, err := m.get(id)
	if err != nil {
		return err
	}
	return s.resize(cols, rows)
}

// Snapshot implements Service.
func (m *Manager) Snapshot(id string) (Snapshot, error) {
	s, err := m.get(id)
	if err != nil {
		return Snapshot{}, err
	}
	return s.snapshot()
}

// SubscribeStream implements Service.
func (m *Manager) SubscribeStream(id, stream string) (*StreamSub, error) {
	s, err := m.get(id)
	if err != nil {
		return nil, err
	}
	return s.subscribeStream(stream)
}

// SubscribeEvents implements Service. A session unknown to this process but
// present on disk (e.g. from before a daemon restart) can be replayed with
// FromSeq >= 1.
func (m *Manager) SubscribeEvents(id string, f EventFilter) (*EventSub, error) {
	s, err := m.get(id)
	if err != nil {
		if f.FromSeq >= 1 && proto.ValidID(id) {
			dir := record.SessionDir(m.o.StateDir, id)
			if _, serr := os.Stat(filepath.Join(dir, record.EventsFile)); serr == nil {
				s = &sess{m: m, id: id, dir: dir, done: true,
					evSubs: map[*evSub]struct{}{}, strSubs: map[string]map[*strSub]struct{}{}}
				return s.subscribeEvents(f)
			}
		}
		return nil, err
	}
	return s.subscribeEvents(f)
}

// Close implements Service: kills the shim connection, finalizes every session
// and waits for all goroutines.
func (m *Manager) Close() error {
	m.cmu.Lock()
	if m.closed {
		m.cmu.Unlock()
		return nil
	}
	m.closed = true
	c := m.conn
	m.cmu.Unlock()
	m.cancel()
	if c != nil {
		c.shutdown(false, "daemon shutting down")
	}
	// Sessions of connections that were already dying finalize on their own;
	// make sure none lingers.
	m.mu.Lock()
	all := make([]*sess, 0, len(m.sessions))
	for _, s := range m.sessions {
		all = append(all, s)
	}
	m.mu.Unlock()
	for _, s := range all {
		s.mu.Lock()
		started := len(s.streams) > 0
		s.mu.Unlock()
		if !started {
			s.fail("daemon shutting down")
		} else {
			s.abort("daemon shutting down")
		}
	}
	for _, s := range all {
		<-s.doneCh
	}
	m.connMu.Lock() // wait out an in-flight start
	m.connMu.Unlock()
	m.wg.Wait()
	return m.daemonLog.Close()
}
