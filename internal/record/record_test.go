package record

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out
}

func TestCastValidAndSplitUTF8(t *testing.T) {
	p := filepath.Join(t.TempDir(), "pty.cast")
	c, err := NewCast(p, 80, 24, map[string]string{"TERM": "xterm"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	snow := []byte("héllo ☃ end")
	// split the snowman (3 bytes) across writes, and a 4-byte emoji too
	i := bytes.Index(snow, []byte("☃"))
	c.Output(snow[:i+1])
	c.Output(snow[i+1 : i+2])
	c.Output(snow[i+2:])
	emoji := []byte("😀")
	for _, b := range emoji {
		c.Output([]byte{b})
	}
	c.Output([]byte("\xff bad"))
	c.Resize(100, 40)
	c.Output([]byte("after"))
	c.Output([]byte{0xe2, 0x98}) // dangling at close
	c.Close()
	c.Close()

	lines := readLines(t, p)
	var hdr map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &hdr); err != nil {
		t.Fatal(err)
	}
	if hdr["version"].(float64) != 2 || hdr["width"].(float64) != 80 || hdr["height"].(float64) != 24 {
		t.Fatalf("hdr %v", hdr)
	}
	var last float64
	var out strings.Builder
	sawResize := false
	for _, l := range lines[1:] {
		var ev []any
		if err := json.Unmarshal([]byte(l), &ev); err != nil || len(ev) != 3 {
			t.Fatalf("bad line %q: %v", l, err)
		}
		ts := ev[0].(float64)
		if ts < last {
			t.Fatalf("time went backwards")
		}
		last = ts
		data := ev[2].(string)
		if !utf8.ValidString(data) {
			t.Fatal("invalid utf8")
		}
		switch ev[1] {
		case "o":
			out.WriteString(data)
		case "r":
			sawResize = data == "100x40"
		}
	}
	if !sawResize {
		t.Fatal("no resize")
	}
	if !strings.Contains(out.String(), "héllo ☃ end😀") {
		t.Fatalf("split runes not rejoined: %q", out.String())
	}
	if !strings.Contains(out.String(), "after"+string(rune(0xFFFD))) {
		t.Fatalf("tail: %q", out.String())
	}
}

func TestStreamLogIdx(t *testing.T) {
	p := filepath.Join(t.TempDir(), "stdout.log")
	s, err := NewStreamLog(p)
	if err != nil {
		t.Fatal(err)
	}
	s.Write([]byte("abc"))
	s.Write(nil)
	s.Write([]byte("defgh"))
	s.Close()
	s.Close()
	b, _ := os.ReadFile(p)
	if string(b) != "abcdefgh" {
		t.Fatalf("%q", b)
	}
	ib, _ := os.ReadFile(p + ".idx")
	if len(ib) != 32 {
		t.Fatalf("idx len %d", len(ib))
	}
	if binary.BigEndian.Uint64(ib[8:]) != 0 || binary.BigEndian.Uint64(ib[24:]) != 3 {
		t.Fatalf("offsets %x", ib)
	}
	if binary.BigEndian.Uint64(ib[0:]) == 0 || binary.BigEndian.Uint64(ib[16:]) < binary.BigEndian.Uint64(ib[0:]) {
		t.Fatal("timestamps")
	}
	es, err := ReadIdx(p + ".idx")
	if err != nil || len(es) != 2 || es[1].Offset != 3 {
		t.Fatalf("%v %v", es, err)
	}
}

func TestEventLogReplay(t *testing.T) {
	p := filepath.Join(t.TempDir(), "events.ndjson")
	if ls, err := Replay(p, 1); err != nil || ls != nil {
		t.Fatal("missing file")
	}
	l, _ := NewEventLog(p)
	for i := 1; i <= 5; i++ {
		if err := l.Append(map[string]any{"seq": i, "type": "x"}); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	l.Close()
	// simulated crash: unterminated tail
	f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(`{"seq":6,"ty`)
	f.Close()
	ls, err := Replay(p, 3)
	if err != nil || len(ls) != 3 || ls[0].Seq != 3 || ls[2].Seq != 5 {
		t.Fatalf("%v %v", ls, err)
	}
	all, _ := Replay(p, 0)
	if len(all) != 5 {
		t.Fatalf("%d", len(all))
	}
}

func castEvents(t *testing.T, path string) (out, in string) {
	t.Helper()
	ls := readLines(t, path)
	for _, l := range ls[1:] {
		var ev [3]any
		if err := json.Unmarshal([]byte(l), &ev); err != nil {
			t.Fatalf("%q: %v", l, err)
		}
		s := ev[2].(string)
		if !utf8.ValidString(s) {
			t.Fatalf("invalid utf8 in %q", l)
		}
		switch ev[1] {
		case "o":
			out += s
		case "i":
			in += s
		}
	}
	return
}

func TestCastInputAndSeparatePending(t *testing.T) {
	p := filepath.Join(t.TempDir(), CastFile)
	c, err := NewCast(p, 80, 24, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	snow := []byte("☃") // 3 bytes
	// interleave split runes on both directions: pending buffers must not mix
	c.Output(snow[:1])
	c.Input(snow[:2])
	c.Output(snow[1:])
	c.Input(snow[2:])
	c.Input([]byte("typed"))
	c.Output([]byte("!"))
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	out, in := castEvents(t, p)
	if out != "☃!" || in != "☃typed" {
		t.Fatalf("out=%q in=%q", out, in)
	}
	if err := c.Input([]byte("x")); err == nil {
		t.Fatal("input after close")
	}
}

func TestCastInputFlushedOnClose(t *testing.T) {
	p := filepath.Join(t.TempDir(), CastFile)
	c, _ := NewCast(p, 80, 24, nil, time.Now())
	c.Input([]byte("a\xe2\x98")) // incomplete tail
	c.Close()
	_, in := castEvents(t, p)
	if in != "a�" && in != "a��" {
		t.Fatalf("%q", in)
	}
}

func TestCastNoOutput(t *testing.T) {
	p := filepath.Join(t.TempDir(), CastFile)
	c, err := NewCastOpts(p, 80, 24, nil, time.Now(), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Output([]byte("ignored")); err != nil {
		t.Fatal(err)
	}
	c.Input([]byte("kept"))
	c.Resize(10, 5)
	c.Close()
	out, in := castEvents(t, p)
	if out != "" || in != "kept" {
		t.Fatalf("out=%q in=%q", out, in)
	}
	ls := readLines(t, p)
	if len(ls) != 3 || !strings.Contains(ls[2], `"r"`) {
		t.Fatalf("%q", ls)
	}
	// header-only cast (nothing recorded) is valid
	p2 := filepath.Join(t.TempDir(), CastFile)
	c2, _ := NewCastOpts(p2, 80, 24, nil, time.Now(), false)
	c2.Output([]byte("x"))
	c2.Close()
	if ls := readLines(t, p2); len(ls) != 1 {
		t.Fatalf("%q", ls)
	}
}

func TestStdinStreamLogIndex(t *testing.T) {
	p := filepath.Join(t.TempDir(), StdinFile)
	l, err := NewStreamLog(p)
	if err != nil {
		t.Fatal(err)
	}
	l.Write([]byte("abc"))
	l.Write([]byte("de"))
	l.Close()
	b, _ := os.ReadFile(p)
	idx, err := ReadIdx(p + IdxSuffix)
	if string(b) != "abcde" || err != nil || len(idx) != 2 || idx[1].Offset != 3 {
		t.Fatalf("%q %+v %v", b, idx, err)
	}
}
