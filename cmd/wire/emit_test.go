package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
)

func runEmit(t *testing.T, in string, o emitOpts) ([]string, string, error) {
	t.Helper()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var errw bytes.Buffer
	res := make(chan []byte)
	go func() { b, _ := io.ReadAll(pr); res <- b }()
	eerr := emitLines(strings.NewReader(in), pw, &errw, o)
	pw.Close()
	out := string(<-res)
	var lines []string
	if out != "" {
		lines = strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	}
	return lines, errw.String(), eerr
}

func TestEmitText(t *testing.T) {
	lines, _, err := runEmit(t, "hello\r\nworld\nlast", emitOpts{Stream: "log"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"type":"text","stream":"log","data":"hello"}`,
		`{"type":"text","stream":"log","data":"world"}`,
		`{"type":"text","stream":"log","data":"last"}`,
	}
	if strings.Join(lines, "|") != strings.Join(want, "|") {
		t.Fatalf("%q", lines)
	}
	lines, _, _ = runEmit(t, "x\n", emitOpts{Type: "progress"})
	if lines[0] != `{"type":"progress","data":"x"}` {
		t.Fatal(lines)
	}
}

func TestEmitTextLongLineSplit(t *testing.T) {
	long := strings.Repeat("a", 200000) + strings.Repeat("\x01é", 30000)
	lines, _, err := runEmit(t, long+"\nnext\n", emitOpts{})
	if err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	for _, l := range lines[:len(lines)-1] {
		if len(l)+1 > 64*1024 {
			t.Fatalf("line too long: %d", len(l))
		}
		var ev textEvent
		if err := json.Unmarshal([]byte(l), &ev); err != nil {
			t.Fatal(err)
		}
		sb.WriteString(ev.Data)
	}
	if sb.String() != long {
		t.Fatal("split data does not reassemble")
	}
	if lines[len(lines)-1] != `{"type":"text","data":"next"}` {
		t.Fatal(lines[len(lines)-1])
	}
}

func TestEmitJSON(t *testing.T) {
	in := "{\"type\": \"progress\", \"data\": {\"pct\": 5}}\nnot json\n\n[1,2]\n{\"data\":1}\n"
	lines, errs, err := runEmit(t, in, emitOpts{JSON: true, Stream: "build"})
	if !errors.Is(err, errEmitSkipped) {
		t.Fatalf("err %v", err)
	}
	want := []string{`{"data":{"pct":5},"stream":"build","type":"progress"}`, `{"data":1,"stream":"build"}`}
	if strings.Join(lines, "|") != strings.Join(want, "|") {
		t.Fatalf("%q", lines)
	}
	if !strings.Contains(errs, "line 2") || !strings.Contains(errs, "line 4") {
		t.Fatalf("stderr %q", errs)
	}
}

func TestEmitJSONOversize(t *testing.T) {
	big := `{"data":"` + strings.Repeat("x", 70000) + `"}` + "\n" + `{"ok":1}` + "\n"
	lines, errs, err := runEmit(t, big, emitOpts{JSON: true})
	if !errors.Is(err, errEmitSkipped) || len(lines) != 1 || lines[0] != `{"ok":1}` || !strings.Contains(errs, "line 1") {
		t.Fatalf("%v %q %q", err, lines, errs)
	}
}

func TestParseDetachKey(t *testing.T) {
	for in, want := range map[string]byte{"ctrl-]": 0x1d, "ctrl-a": 1, "CTRL-Q": 0x11, "ctrl-\\": 0x1c, "ctrl-_": 0x1f} {
		got, err := parseDetachKey(in)
		if err != nil || got != want {
			t.Errorf("%s: %v %v", in, got, err)
		}
	}
	for _, in := range []string{"", "x", "ctrl-", "ctrl-ab", "ctrl-1", "ctrl-@"} {
		if _, err := parseDetachKey(in); err == nil {
			t.Errorf("%q should fail", in)
		}
	}
}
