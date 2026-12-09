package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"unicode/utf8"

	"github.com/jerrybalmer1/parallel.wire/internal/proto"
)

type emitOpts struct {
	Stream string
	Type   string
	JSON   bool
}

// errEmitSkipped is returned by emitLines when some input lines were invalid.
var errEmitSkipped = errors.New("some input lines were skipped")

func runEmitCmd(args []string) int {
	fs := flag.NewFlagSet("emit", flag.ContinueOnError)
	var o emitOpts
	fs.StringVar(&o.Stream, "stream", "", "named event stream ([a-z0-9._-]{1,64})")
	fs.StringVar(&o.Type, "type", "", `event type (default "text")`)
	fs.BoolVar(&o.JSON, "json", false, "stdin lines are JSON objects; pass them through")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "wire emit: unexpected arguments")
		return 2
	}
	if o.Stream != "" && !proto.ValidStreamName(o.Stream) {
		fmt.Fprintf(os.Stderr, "wire emit: invalid --stream %q (want [a-z0-9._-]{1,64})\n", o.Stream)
		return 2
	}
	v := os.Getenv("WIRE_EVENT_FD")
	if v == "" {
		fmt.Fprintln(os.Stderr, "wire emit: WIRE_EVENT_FD is not set (not running inside a wire session?)")
		return 1
	}
	fd, err := strconv.Atoi(v)
	if err != nil || fd < 3 {
		fmt.Fprintf(os.Stderr, "wire emit: invalid WIRE_EVENT_FD %q\n", v)
		return 1
	}
	f := os.NewFile(uintptr(fd), "wire-event-fd")
	if f == nil {
		fmt.Fprintf(os.Stderr, "wire emit: WIRE_EVENT_FD %d is not a valid descriptor\n", fd)
		return 1
	}
	defer f.Close()
	if err := emitLines(os.Stdin, f, os.Stderr, o); err != nil {
		if !errors.Is(err, errEmitSkipped) {
			fmt.Fprintln(os.Stderr, "wire emit:", err)
		}
		return 1
	}
	return 0
}

// emitLines reads r line by line and writes one event per line to w, each in
// a single Write call. Diagnostics go to errw.
//
// Text mode: each line becomes {"type":<type|"text">,"stream":S?,"data":line}.
// A line whose event would exceed proto.MaxEventLine (64 KiB incl. newline) is
// SPLIT into several consecutive events (never truncated); data is cut at
// UTF-8 boundaries where possible.
// JSON mode: each line must be a JSON object (<= 64 KiB); it is re-encoded
// compactly with "stream"/"type" filled in when given and absent. Invalid or
// oversize lines are reported to errw and skipped; errEmitSkipped is returned
// at the end.
func emitLines(r io.Reader, w io.Writer, errw io.Writer, o emitOpts) error {
	typ := o.Type
	if typ == "" && !o.JSON {
		typ = "text"
	}
	br := bufio.NewReaderSize(r, proto.MaxEventLine)
	skipped := false
	lineNo := 0
	var acc, carry []byte
	overflow := false
	for {
		frag, isPrefix, err := br.ReadLine() // strips trailing \n or \r\n
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		if o.JSON {
			if !overflow {
				if len(acc)+len(frag) > proto.MaxEventLine {
					overflow = true
					acc = nil
				} else {
					acc = append(acc, frag...)
				}
			}
			if isPrefix {
				continue
			}
			lineNo++
			line, ov := acc, overflow
			acc, overflow = nil, false
			if ov {
				fmt.Fprintf(errw, "wire emit: line %d: longer than %d bytes, skipped\n", lineNo, proto.MaxEventLine)
				skipped = true
				continue
			}
			if len(trimSpace(line)) == 0 {
				continue
			}
			if err := emitJSON(w, line, o, typ); err != nil {
				var se *skipError
				if errors.As(err, &se) {
					fmt.Fprintf(errw, "wire emit: line %d: %v, skipped\n", lineNo, se.msg)
					skipped = true
					continue
				}
				return err
			}
			continue
		}
		// text mode: every fragment is emitted (split lines stay in order);
		// a multi-byte rune cut by the read buffer is carried to the next fragment.
		data := append(carry, frag...)
		carry = nil
		if isPrefix {
			cut := incompleteTail(data)
			carry = append([]byte(nil), data[len(data)-cut:]...)
			data = data[:len(data)-cut]
		}
		if len(data) == 0 && isPrefix {
			continue
		}
		if err := emitText(w, data, o.Stream, typ); err != nil {
			return err
		}
	}
	if skipped {
		return errEmitSkipped
	}
	return nil
}

type skipError struct{ msg string }

func (e *skipError) Error() string { return e.msg }

func trimSpace(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t') {
		b = b[1:]
	}
	for len(b) > 0 && (b[len(b)-1] == ' ' || b[len(b)-1] == '\t') {
		b = b[:len(b)-1]
	}
	return b
}

type textEvent struct {
	Type   string `json:"type"`
	Stream string `json:"stream,omitempty"`
	Data   string `json:"data"`
}

func emitText(w io.Writer, data []byte, stream, typ string) error {
	for first := true; first || len(data) > 0; first = false {
		n := min(len(data), 16*1024)
		for {
			for n > 0 && n < len(data) && !utf8.RuneStart(data[n]) {
				n--
			}
			if n == 0 {
				n = min(len(data), 1) // pathological; encode single byte
			}
			b, err := json.Marshal(textEvent{Type: typ, Stream: stream, Data: string(data[:n])})
			if err != nil {
				return err
			}
			if len(b)+1 <= proto.MaxEventLine || n <= 1 {
				b = append(b, '\n')
				if _, err := w.Write(b); err != nil {
					return err
				}
				data = data[n:]
				break
			}
			n /= 2
		}
	}
	return nil
}

func emitJSON(w io.Writer, line []byte, o emitOpts, typ string) error {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(line, &obj); err != nil || obj == nil {
		return &skipError{"not a JSON object"}
	}
	setIfAbsent := func(k, v string) {
		if v == "" {
			return
		}
		if _, ok := obj[k]; !ok {
			b, _ := json.Marshal(v)
			obj[k] = b
		}
	}
	setIfAbsent("stream", o.Stream)
	setIfAbsent("type", typ)
	b, err := json.Marshal(obj)
	if err != nil {
		return &skipError{"cannot re-encode"}
	}
	if len(b)+1 > proto.MaxEventLine {
		return &skipError{fmt.Sprintf("event longer than %d bytes", proto.MaxEventLine)}
	}
	b = append(b, '\n')
	_, err = w.Write(b)
	return err
}

// incompleteTail returns the length of a trailing incomplete UTF-8 sequence.
func incompleteTail(b []byte) int {
	for i := 1; i <= 3 && i <= len(b); i++ {
		c := b[len(b)-i]
		if utf8.RuneStart(c) {
			if utf8.FullRune(b[len(b)-i:]) {
				return 0
			}
			return i
		}
	}
	return 0
}
