package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var b bytes.Buffer
	if err := WriteFrame(&b, []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&b)
	if err != nil || string(got) != `{"a":1}` {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestFrameLimits(t *testing.T) {
	if err := WriteFrame(&bytes.Buffer{}, make([]byte, MaxFrameSize+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("write oversize: %v", err)
	}
	if err := WriteFrame(&bytes.Buffer{}, nil); !errors.Is(err, ErrEmptyFrame) {
		t.Fatalf("write empty: %v", err)
	}
	// Oversize header: must fail without reading the body.
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 1<<20)
	if _, err := ReadFrame(bytes.NewReader(hdr[:])); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("read oversize: %v", err)
	}
	binary.BigEndian.PutUint32(hdr[:], 0)
	if _, err := ReadFrame(bytes.NewReader(hdr[:])); !errors.Is(err, ErrEmptyFrame) {
		t.Fatalf("read empty: %v", err)
	}
	// Truncated body.
	binary.BigEndian.PutUint32(hdr[:], 10)
	if _, err := ReadFrame(bytes.NewReader(append(hdr[:], 'x'))); err == nil {
		t.Fatal("expected truncation error")
	}
	// Max-size frame is fine.
	var b bytes.Buffer
	if err := WriteFrame(&b, bytes.Repeat([]byte{'x'}, MaxFrameSize)); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadFrame(&b); err != nil || len(got) != MaxFrameSize {
		t.Fatalf("max frame: %v", err)
	}
}

func TestMessagesRoundTrip(t *testing.T) {
	msgs := []any{
		&Hello{ProtoVersion: Version},
		&Spawn{ID: "s1", Kind: KindExec, Argv: []string{"sh", "-c", "true"}, Env: []string{"A=b"}, Cwd: "/"},
		&Spawn{ID: "s2", Kind: KindPTY, Argv: []string{"sh"}, Cols: 80, Rows: 24},
		&Spawned{ID: "s1"},
		&Open{ID: "s1", Stream: StreamStdout},
		&Resize{ID: "s2", Cols: 100, Rows: 30},
		&Signal{ID: "s1", Sig: "TERM"},
		&CloseStdin{ID: "s1"},
		&Exited{ID: "s1", Code: 3},
		&Exited{ID: "s1", Code: -1, Signal: "KILL"},
		&Error{ID: "s1", Message: "boom"},
	}
	for _, m := range msgs {
		var b bytes.Buffer
		if err := WriteMsg(&b, m); err != nil {
			t.Fatalf("%T write: %v", m, err)
		}
		got, err := ReadMsg(&b)
		if err != nil {
			t.Fatalf("%T read: %v", m, err)
		}
		if got == nil {
			t.Fatalf("%T nil", m)
		}
	}
}

func TestHelloVersionMismatch(t *testing.T) {
	_, err := Unmarshal([]byte(`{"type":"hello","proto_version":99}`))
	if !errors.Is(err, ErrVersion) {
		t.Fatalf("got %v", err)
	}
}

func TestRejectsBadInput(t *testing.T) {
	cases := map[string]string{
		"unknown type":   `{"type":"nope"}`,
		"no type":        `{}`,
		"not json":       `garbage`,
		"unknown field":  `{"type":"close_stdin","id":"a","extra":1}`,
		"trailing":       `{"type":"close_stdin","id":"a"} {}`,
		"bad id":         `{"type":"close_stdin","id":"../x"}`,
		"empty id":       `{"type":"close_stdin","id":""}`,
		"long id":        `{"type":"close_stdin","id":"` + strings.Repeat("a", 65) + `"}`,
		"bad kind":       `{"type":"spawn","id":"a","kind":"x","argv":["a"]}`,
		"no argv":        `{"type":"spawn","id":"a","kind":"exec","argv":[]}`,
		"pty no size":    `{"type":"spawn","id":"a","kind":"pty","argv":["a"]}`,
		"exec with size": `{"type":"spawn","id":"a","kind":"exec","argv":["a"],"cols":1,"rows":1}`,
		"huge size":      `{"type":"resize","id":"a","cols":99999,"rows":1}`,
		"zero size":      `{"type":"resize","id":"a","cols":0,"rows":1}`,
		"bad signal":     `{"type":"signal","id":"a","sig":"SEGV"}`,
		"bad stream":     `{"type":"open","id":"a","stream":"nope"}`,
		"wrong type":     `{"type":"exited","id":1}`,
	}
	for name, in := range cases {
		if _, err := Unmarshal([]byte(in)); err == nil {
			t.Errorf("%s: accepted %s", name, in)
		}
	}
}

func TestHeader(t *testing.T) {
	var b bytes.Buffer
	if err := WriteHeader(&b, StreamHeader{ID: "s1", Stream: StreamStderr}); err != nil {
		t.Fatal(err)
	}
	h, err := ReadHeader(&b)
	if err != nil || h.ID != "s1" || h.Stream != StreamStderr {
		t.Fatalf("%+v %v", h, err)
	}
	if err := WriteHeader(&b, StreamHeader{ID: "s1", Stream: "x"}); err == nil {
		t.Fatal("bad stream accepted")
	}
	b.Reset()
	WriteFrame(&b, []byte(`{"id":"s1","stream":"pty","z":1}`))
	if _, err := ReadHeader(&b); err == nil {
		t.Fatal("unknown field accepted")
	}
}

func TestNames(t *testing.T) {
	for _, ok := range []string{"build", "a.b-c_d", "0"} {
		if !ValidStreamName(ok) {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"", "Build", "a b", strings.Repeat("a", 65), "a/b"} {
		if ValidStreamName(bad) {
			t.Errorf("%q should be invalid", bad)
		}
	}
}

func TestStreamsFor(t *testing.T) {
	if len(StreamsFor(KindExec)) != 4 || len(StreamsFor(KindPTY)) != 2 {
		t.Fatal("stream sets")
	}
	for _, s := range StreamsFor(KindExec) {
		if !ValidStream(KindExec, s) {
			t.Fatal(s)
		}
	}
	if ValidStream(KindPTY, StreamStdout) {
		t.Fatal("pty must not have stdout")
	}
}

func FuzzUnmarshal(f *testing.F) {
	f.Add([]byte(`{"type":"hello","proto_version":1}`))
	f.Fuzz(func(t *testing.T, b []byte) { Unmarshal(b) })
}
