// Package transporttest is a conformance suite for engine.Transport
// implementations. Call Run from your own tests:
//
//	func TestMyTransport(t *testing.T) {
//		transporttest.Run(t, func(t *testing.T) engine.Transport { return myTransport(t) })
//	}
//
// newTransport is called once per subtest (and more than once in some); every
// returned Transport must reach an equivalent, fresh shim whose environment
// provides `cat`, `sh`, `sleep` and `kill`, and whose process table is shared
// between the transports it hands out (the Close test checks from a second
// connection that a process of the first one is gone).
//
// Subtests and what they assert:
//
//	Bytes8BitClean    all 256 byte values, repeated, round-trip through `cat` exactly
//	Throughput32MiB   32 MiB of seeded pseudo-random data up and down at once, sha256 equal
//	CloseEndsShim     closing the engine / the raw pipe ends the remote shim promptly;
//	                  Close is idempotent
//	StartHonoursCtx   pre-cancelled ctx: error, promptly, no goroutine leak; ctx cancelled
//	                  while Start runs: Start returns (no hang); ctx cancelled after a
//	                  successful Start: the pipe fails (Read returns an error) within 10 s
package transporttest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jerrybalmer1/parallel.wire/wire"
	"github.com/jerrybalmer1/parallel.wire/wire/engine"
)

// Run executes the conformance suite against transports from newTransport.
func Run(t *testing.T, newTransport func(t *testing.T) engine.Transport) {
	t.Run("Bytes8BitClean", func(t *testing.T) { bytesClean(t, newTransport) })
	t.Run("Throughput32MiB", func(t *testing.T) { throughput(t, newTransport) })
	t.Run("CloseEndsShim", func(t *testing.T) { closeEndsShim(t, newTransport) })
	t.Run("StartHonoursCtx", func(t *testing.T) { startHonoursCtx(t, newTransport) })
}

func newEngine(t *testing.T, tr engine.Transport) *engine.Engine {
	t.Helper()
	e, err := engine.New(engine.Options{
		StateDir:  t.TempDir(),
		Transport: tr,
		SubBuffer: 4096,
		Record:    wire.RecordOptions{Output: wire.Bool(false)},
	})
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	return e
}

// startPaused creates a paused exec session and subscribes to its stdout.
func startPaused(t *testing.T, e *engine.Engine, argv ...string) (wire.Info, *engine.StreamSubscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	info, err := e.Create(ctx, wire.CreateParams{Kind: "exec", Argv: argv, Paused: true})
	if err != nil {
		t.Fatalf("Create %v: %v (does the remote environment have %s?)", argv, err, argv[0])
	}
	sub, err := e.SubscribeStream(ctx, info.ID, "stdout")
	if err != nil {
		t.Fatalf("SubscribeStream: %v", err)
	}
	if err := e.Start(ctx, info.ID); err != nil {
		t.Fatalf("Start session: %v", err)
	}
	return info, sub
}

// catRoundTrip pipes data through `cat` (writing and reading concurrently)
// and returns the sha256 and length of what came back, plus (if keep) the bytes.
func catRoundTrip(t *testing.T, e *engine.Engine, data []byte, keep bool, timeout time.Duration) (sum [32]byte, n int, got []byte) {
	t.Helper()
	info, sub := startPaused(t, e, "cat")
	defer sub.Close()
	deadline := time.After(timeout)

	werr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		for off := 0; off < len(data); off += 32 << 10 {
			end := off + 32<<10
			if end > len(data) {
				end = len(data)
			}
			if err := e.Input(ctx, info.ID, data[off:end]); err != nil {
				werr <- fmt.Errorf("Input at offset %d: %w", off, err)
				return
			}
		}
		werr <- e.CloseStdin(ctx, info.ID)
	}()

	wc := (<-chan error)(werr)
	h := sha256.New()
	var buf bytes.Buffer
	for {
		select {
		case it, ok := <-sub.C:
			if !ok {
				if wc != nil {
					select {
					case err := <-wc:
						if err != nil {
							t.Fatalf("writer: %v", err)
						}
					case <-deadline:
						t.Fatalf("writer did not finish within %v", timeout)
					}
				}
				copy(sum[:], h.Sum(nil))
				return sum, n, buf.Bytes()
			}
			if it.Dropped > 0 {
				t.Fatalf("subscription dropped %d bytes/items after %d bytes received (subscriber overflow)", it.Dropped, n)
			}
			h.Write(it.Data)
			n += len(it.Data)
			if keep {
				buf.Write(it.Data)
			}
		case err := <-wc:
			if err != nil {
				t.Fatalf("writer: %v", err)
			}
			wc = nil
		case <-deadline:
			t.Fatalf("timeout after %v: received %d of %d bytes (deadlock or lost data?)", timeout, n, len(data))
		}
	}
}

func bytesClean(t *testing.T, newTransport func(*testing.T) engine.Transport) {
	e := newEngine(t, newTransport(t))
	defer e.Close()
	var data []byte
	for rep := 0; rep < 64; rep++ {
		for b := 0; b < 256; b++ {
			data = append(data, byte(b))
		}
	}
	// Troublesome sequences, back to back: NUL, LF, CR, CRLF, ^Z, 0xff, ^D, ESC.
	data = append(data, 0x00, 0x0a, 0x0d, 0x0d, 0x0a, 0x1a, 0xff, 0xff, 0x04, 0x1b, 0x00, 0x00)
	_, n, got := catRoundTrip(t, e, data, true, 60*time.Second)
	if !bytes.Equal(got, data) {
		i := 0
		for i < len(got) && i < len(data) && got[i] == data[i] {
			i++
		}
		t.Fatalf("not 8-bit clean: sent %d bytes, received %d; first difference at offset %d", len(data), n, i)
	}
}

func throughput(t *testing.T, newTransport func(*testing.T) engine.Transport) {
	if testing.Short() {
		t.Skip("short mode")
	}
	e := newEngine(t, newTransport(t))
	defer e.Close()
	const size = 32 << 20
	data := make([]byte, size)
	rand.New(rand.NewSource(0x5eed)).Read(data)
	want := sha256.Sum256(data)
	got, n, _ := catRoundTrip(t, e, data, false, 3*time.Minute)
	if n != size {
		t.Fatalf("received %d bytes, sent %d", n, size)
	}
	if got != want {
		t.Fatalf("sha256 mismatch: sent %x, received %x (same length %d: corruption)", want, got, n)
	}
}

func closeEndsShim(t *testing.T, newTransport func(*testing.T) engine.Transport) {
	t.Run("EngineClose", func(t *testing.T) {
		e1 := newEngine(t, newTransport(t))
		_, sub := startPaused(t, e1, "sh", "-c", "echo $$; exec sleep 300")
		var line []byte
		timeout := time.After(30 * time.Second)
		for !bytes.Contains(line, []byte("\n")) {
			select {
			case it, ok := <-sub.C:
				if !ok {
					t.Fatalf("stdout closed before the pid line; got %q", line)
				}
				line = append(line, it.Data...)
			case <-timeout:
				t.Fatalf("no pid line within 30s; got %q", line)
			}
		}
		pid, err := strconv.Atoi(strings.TrimSpace(strings.SplitN(string(line), "\n", 2)[0]))
		if err != nil || pid <= 1 {
			t.Fatalf("bad pid line %q: %v", line, err)
		}
		done := make(chan struct{})
		go func() { e1.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Fatal("Engine.Close did not return within 30s")
		}

		e2 := newEngine(t, newTransport(t))
		defer e2.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		end := time.Now().Add(10 * time.Second)
		for {
			info, err := e2.Create(ctx, wire.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", aliveScript, "alive", strconv.Itoa(pid)}})
			if err != nil {
				t.Fatalf("Create kill -0 (needs `kill` in the remote environment): %v", err)
			}
			var gone bool
			for time.Now().Before(end.Add(5 * time.Second)) {
				got, err := e2.Get(ctx, info.ID)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if got.State != wire.StateRunning {
					gone = got.ExitCode != nil && *got.ExitCode != 0
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if gone {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("process %d (from the closed engine's session) still alive 10s after Engine.Close: closing the pipe did not end the shim", pid)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})

	t.Run("RawClose", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		c, err := newTransport(t).Start(ctx)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		readErr := make(chan error, 1)
		go func() {
			_, err := c.Read(make([]byte, 4096))
			readErr <- err
		}()
		time.Sleep(200 * time.Millisecond)
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Fatal("Close did not return within 10s")
		}
		select {
		case err := <-readErr:
			if err == nil {
				t.Fatal("a Read blocked across Close returned nil error")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a Read blocked across Close did not return within 5s")
		}
		if _, err := c.Read(make([]byte, 1)); err == nil {
			t.Fatal("Read after Close returned nil error")
		}
		second := make(chan struct{})
		go func() { c.Close(); close(second) }()
		select {
		case <-second:
		case <-time.After(5 * time.Second):
			t.Fatal("second Close hung (Close must be idempotent)")
		}
	})
}

func startHonoursCtx(t *testing.T, newTransport func(*testing.T) engine.Transport) {
	t.Run("PreCancelled", func(t *testing.T) {
		tr := newTransport(t)
		runtime.GC()
		before := runtime.NumGoroutine()
		for i := 0; i < 10; i++ {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			type res struct {
				c   io.ReadWriteCloser
				err error
			}
			ch := make(chan res, 1)
			go func() { c, err := tr.Start(ctx); ch <- res{c, err} }()
			select {
			case r := <-ch:
				if r.err == nil {
					r.c.Close()
					t.Fatal("Start with an already-cancelled context returned no error")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Start with an already-cancelled context did not return within 10s")
			}
		}
		time.Sleep(500 * time.Millisecond)
		if after := runtime.NumGoroutine(); after > before+5 {
			t.Fatalf("goroutines leaked by cancelled Starts: %d before, %d after 10 calls", before, after)
		}
	})

	t.Run("CancelledDuringStart", func(t *testing.T) {
		tr := newTransport(t)
		for i, d := range []time.Duration{0, time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond, 100 * time.Millisecond} {
			ctx, cancel := context.WithTimeout(context.Background(), d)
			type res struct {
				c   io.ReadWriteCloser
				err error
			}
			ch := make(chan res, 1)
			go func() { c, err := tr.Start(ctx); ch <- res{c, err} }()
			select {
			case r := <-ch:
				if r.err == nil {
					r.c.Close() // it won the race: fine
				}
			case <-time.After(15 * time.Second):
				t.Fatalf("attempt %d: Start with a context that expires after %v did not return within 15s", i, d)
			}
			cancel()
		}
	})

	t.Run("CancelAfterStart", func(t *testing.T) {
		tr := newTransport(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c, err := tr.Start(ctx)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer c.Close()
		readErr := make(chan error, 1)
		go func() {
			_, err := c.Read(make([]byte, 4096))
			readErr <- err
		}()
		time.Sleep(200 * time.Millisecond)
		cancel()
		select {
		case err := <-readErr:
			if err == nil {
				t.Fatal("Read returned nil error after the Start context was cancelled")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("pipe still readable/blocked 10s after the Start context was cancelled (the transport must tear down on ctx cancel)")
		}
	})
}

// aliveScript exits 0 iff process $1 exists and is not a zombie (a killed
// process reparented to a PID 1 that never reaps, as in bare containers, stays
// a zombie and still answers `kill -0`). Only sh builtins and `kill` are used.
const aliveScript = `kill -0 "$1" 2>/dev/null || exit 1
while read -r k v; do
  if [ "$k" = "State:" ]; then case "$v" in Z*) exit 1;; esac; fi
done < "/proc/$1/status" 2>/dev/null
exit 0`
