package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
	"github.com/jerrybalmer1/parallel.wire/internal/session"
	"github.com/jerrybalmer1/parallel.wire/wire"
)

type waitFake struct {
	*runFake
	fn  func(p wire.WaitParams) (wire.WaitResult, error)
	got wire.WaitParams
}

func (f *waitFake) Wait(_ context.Context, p wire.WaitParams) (wire.WaitResult, error) {
	f.got = p
	return f.fn(p)
}

func TestExecWait(t *testing.T) {
	snap := &wire.Snapshot{Cols: 10, Rows: 2, Lines: []string{"hello", "$"}}
	cases := []struct {
		name string
		res  wire.WaitResult
		err  error
		json bool
		code int
		out  string
		errs string
	}{
		{"matched lines", wire.WaitResult{Matched: true, Condition: "text", Snapshot: snap}, nil, false, 0, "hello\n$\n", ""},
		{"matched json", wire.WaitResult{Matched: true, Condition: "text", Snapshot: snap}, nil, true,
			0, `{"matched":true,"timed_out":false,"condition":"text","snapshot":{"cols":10,"rows":2,"cursor_x":0,"cursor_y":0,"lines":["hello","$"]}}` + "\n", ""},
		{"exec exited no snapshot", wire.WaitResult{Matched: true, Condition: "exited"}, nil, false, 0, "", ""},
		{"timeout", wire.WaitResult{TimedOut: true, Snapshot: snap}, nil, false, 124, "hello\n$\n", "timed out"},
		{"timeout json", wire.WaitResult{TimedOut: true}, nil, true, 124, `{"matched":false,"timed_out":true}` + "\n", "timed out"},
		{"ended", wire.WaitResult{}, nil, false, 1, "", "ended without a match"},
		{"error", wire.WaitResult{}, fmt.Errorf("%w: nope", session.ErrNotFound), false, 1, "", "not found"},
		{"not recorded", wire.WaitResult{}, fmt.Errorf("%w: no cast", session.ErrNotRecorded), false, 1, "", "not recorded"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &waitFake{runFake: newRunFake(), fn: func(wire.WaitParams) (wire.WaitResult, error) { return tc.res, tc.err }}
			c := startFake(t, f)
			var out, errb sbuf
			p := wire.WaitParams{Session: "r1", Text: "hello", TimeoutMS: 50}
			if got := execWait(context.Background(), c, p, tc.json, &out, &errb); got != tc.code {
				t.Fatalf("exit %d want %d; stderr %q", got, tc.code, errb.String())
			}
			if out.String() != tc.out {
				t.Fatalf("stdout %q want %q", out.String(), tc.out)
			}
			if !strings.Contains(errb.String(), tc.errs) {
				t.Fatalf("stderr %q want %q", errb.String(), tc.errs)
			}
			if f.got.Session != "r1" || f.got.Text != "hello" || f.got.TimeoutMS != 50 {
				t.Fatalf("params %+v", f.got)
			}
		})
	}
}

func TestWaitUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{"s1"},                          // no condition
		{"--text", "x"},                 // no session
		{"--text", "x", "a", "b"},       // two sessions
		{"--bogus", "--text", "x", "s"}, // unknown flag
		{"--stable-ms", "-5", "s"},
		{"--timeout-ms", "-1", "--exited", "s"},
	} {
		if got := runWait(args); got != 2 {
			t.Errorf("runWait(%v) = %d, want 2", args, got)
		}
	}
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	done := make(chan string)
	go func() { b, _ := io.ReadAll(r); done <- string(b) }()
	fn()
	os.Stdout = old
	w.Close()
	return <-done
}

func TestVersion(t *testing.T) {
	if out := captureStdout(t, func() {
		if got := runVersion(nil); got != 0 {
			t.Fatal(got)
		}
	}); out != "wire "+version+"\n" {
		t.Fatalf("%q", out)
	}
	out := captureStdout(t, func() {
		if got := runVersion([]string{"--json"}); got != 0 {
			t.Fatal(got)
		}
	})
	if strings.Count(out, "\n") != 1 || !strings.HasSuffix(out, "\n") {
		t.Fatalf("want one line: %q", out)
	}
	var vi wire.VersionInfo
	if err := json.Unmarshal([]byte(out), &vi); err != nil {
		t.Fatal(err)
	}
	if vi != (wire.VersionInfo{Version: version, ProtoVersion: proto.Version, OS: runtime.GOOS, Arch: runtime.GOARCH}) {
		t.Fatalf("%+v", vi)
	}
	for _, args := range [][]string{{"--bogus"}, {"extra"}, {"--json", "x"}} {
		if got := runVersion(args); got != 2 {
			t.Errorf("runVersion(%v) = %d, want 2", args, got)
		}
	}
	if got := run([]string{"version", "--nope"}); got != 2 {
		t.Fatalf("run version --nope = %d", got)
	}
}

func TestResolveTransport(t *testing.T) {
	cases := []struct {
		name, rt, kind, wantRT string
		err                    bool
	}{
		{"local", "", "local", "", false},
		{"container", "", "container", "", false},
		{"container", "podman", "container", "podman", false},
		{"podman", "", "container", "podman", false},
		{"podman", "podman", "container", "podman", false},
		{"docker", "", "container", "docker", false},
		{"docker", "podman", "", "", true},
		{"podman", "docker", "", "", true},
		{"nope", "", "", "", true},
	}
	for _, tc := range cases {
		kind, rt, err := resolveTransport(tc.name, tc.rt)
		if (err != nil) != tc.err || kind != tc.kind || rt != tc.wantRT {
			t.Errorf("resolveTransport(%q,%q) = %q,%q,%v", tc.name, tc.rt, kind, rt, err)
		}
	}
}

func TestDaemonTransportUsageErrors(t *testing.T) {
	dir := t.TempDir()
	for _, args := range [][]string{
		{"--transport", "container"}, // needs --container
		{"--transport", "podman"},    // needs --container
		{"--transport", "docker", "--runtime", "podman", "--container", "c"}, // conflict
		{"--transport", "bogus"},
	} {
		args = append(args, "--socket", dir+"/x.sock", "--state-dir", dir)
		if got := runDaemon(args); got != 2 {
			t.Errorf("runDaemon(%v) = %d, want 2", args, got)
		}
	}
}

func TestRecordFromFlags(t *testing.T) {
	parse := func(args ...string) *wire.RecordOptions {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		o := fs.Bool("record-output", true, "")
		i := fs.Bool("record-input", false, "")
		e := fs.Bool("record-events", true, "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return recordFromFlags(fs, *o, *i, *e)
	}
	if r := parse(); r != nil {
		t.Fatalf("no flags: %+v", r)
	}
	r := parse("--record-input=true", "--record-output=false")
	if r == nil || r.Events != nil || r.Input == nil || !*r.Input || r.Output == nil || *r.Output {
		t.Fatalf("%+v", r)
	}
	// an explicit value equal to the flag default is still sent
	if r := parse("--record-events=true"); r == nil || r.Events == nil || !*r.Events || r.Input != nil || r.Output != nil {
		t.Fatalf("%+v", r)
	}
}

func TestExecRunSendsRecord(t *testing.T) {
	f := newRunFake()
	f.end(ev(2, wire.EvSessionExited, map[string]any{"code": 0, "signal": ""}))
	c := startFake(t, f)
	o, _, _ := runOpts(strings.NewReader(""))
	o.record = &wire.RecordOptions{Input: wire.Bool(true)}
	if got := execRun(context.Background(), c, o); got != 0 {
		t.Fatalf("exit %d", got)
	}
	r := f.created.Record
	if r == nil || r.Input == nil || !*r.Input || r.Output != nil || r.Events != nil {
		t.Fatalf("%+v", r)
	}
}

func TestEventsNotRecordedMessage(t *testing.T) {
	// wire events reports -32005 clearly
	f := &notRecFake{runFake: newRunFake()}
	c := startFake(t, f)
	err := streamEvents(context.Background(), c, "r1", wire.EventFilter{FromSeq: 1}, io.Discard)
	if err == nil || !errors.Is(err, wire.ErrNotRecorded) {
		t.Fatalf("%v", err)
	}
}

type notRecFake struct{ *runFake }

func (f *notRecFake) SubscribeEvents(string, wire.EventFilter) (*session.EventSub, error) {
	return nil, fmt.Errorf("%w: events were not recorded", session.ErrNotRecorded)
}
