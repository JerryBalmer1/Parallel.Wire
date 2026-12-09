package screen

import (
	"reflect"
	"testing"
)

// Backend conformance tests: expectations follow xterm behaviour.

func feed(s Screen, str string) Snapshot {
	s.Write([]byte(str))
	return s.Snapshot()
}

func wantLines(t *testing.T, sn Snapshot, want ...string) {
	t.Helper()
	if len(sn.Lines) != sn.Rows {
		t.Fatalf("len(Lines)=%d, Rows=%d", len(sn.Lines), sn.Rows)
	}
	for len(want) < sn.Rows {
		want = append(want, "")
	}
	if !reflect.DeepEqual(sn.Lines, want) {
		t.Fatalf("lines\n got %q\nwant %q", sn.Lines, want)
	}
}

func wantCursor(t *testing.T, sn Snapshot, x, y int) {
	t.Helper()
	if sn.CursorX != x || sn.CursorY != y {
		t.Fatalf("cursor %d,%d want %d,%d", sn.CursorX, sn.CursorY, x, y)
	}
}

func TestConfInsertReplaceMode(t *testing.T) {
	s := New(12, 3)
	feed(s, "abcdef\r")
	sn := feed(s, "\x1b[4hXY") // insert
	wantLines(t, sn, "XYabcdef")
	wantCursor(t, sn, 2, 0)
	sn = feed(s, "\r\x1b[4lZZ") // replace
	wantLines(t, sn, "ZZabcdef")
	wantCursor(t, sn, 2, 0)
	// insert pushes text off the right edge
	s = New(6, 2)
	feed(s, "abcdef\r")
	sn = feed(s, "\x1b[4h12")
	wantLines(t, sn, "12abcd")
}

func TestConfAlternateScreen(t *testing.T) {
	s := New(12, 5)
	feed(s, "primary\r\nline2\x1b[3;4H")
	sn := feed(s, "\x1b[?1049h")
	wantLines(t, sn) // blank
	sn = feed(s, "\x1b[2J\x1b[Halt content\r\nrow2")
	wantLines(t, sn, "alt content", "row2")
	sn = feed(s, "\x1b[?1049l")
	wantLines(t, sn, "primary", "line2")
	wantCursor(t, sn, 3, 2)
	// primary still writable afterwards
	sn = feed(s, "Q")
	wantLines(t, sn, "primary", "line2", "   Q")
}

func TestConfAltScreenResize(t *testing.T) {
	s := New(12, 5)
	feed(s, "primary\x1b[?1049h\x1b[Halt")
	s.Resize(20, 8)
	sn := s.Snapshot()
	if sn.Cols != 20 || sn.Rows != 8 || len(sn.Lines) != 8 {
		t.Fatalf("%+v", sn)
	}
	s.Resize(5, 3)
	feed(s, "xyz\r\nzzz")
	sn = feed(s, "\x1b[?1049l")
	if sn.Cols != 5 || sn.Rows != 3 || len(sn.Lines) != 3 {
		t.Fatalf("%+v", sn)
	}
}

func rows5(s Screen) {
	feed(s, "\x1b[r\x1b[2J\x1b[HL0\r\nL1\r\nL2\r\nL3\r\nL4")
}

func TestConfScrollRegion(t *testing.T) {
	s := New(10, 5)
	rows5(s)
	sn := feed(s, "\x1b[2;4r") // region rows idx 1..3; cursor homes
	wantCursor(t, sn, 0, 0)
	// LF at bottom margin
	feed(s, "\x1b[4;1H")
	sn = feed(s, "\n")
	wantLines(t, sn, "L0", "L2", "L3", "", "L4")
	wantCursor(t, sn, 0, 3)

	// CSI S scroll up within region
	rows5(s)
	feed(s, "\x1b[2;4r")
	sn = feed(s, "\x1b[S")
	wantLines(t, sn, "L0", "L2", "L3", "", "L4")

	// CSI T scroll down within region
	rows5(s)
	feed(s, "\x1b[2;4r")
	sn = feed(s, "\x1b[T")
	wantLines(t, sn, "L0", "", "L1", "L2", "L4")

	// LF outside region (below bottom margin) does not scroll
	rows5(s)
	feed(s, "\x1b[2;4r\x1b[5;1H")
	sn = feed(s, "\n")
	wantLines(t, sn, "L0", "L1", "L2", "L3", "L4")
	wantCursor(t, sn, 0, 4)

	// reset region: full-screen scrolling again
	feed(s, "\x1b[r\x1b[5;1H\n")
	sn = s.Snapshot()
	wantLines(t, sn, "L1", "L2", "L3", "L4", "")
}

func TestConfReverseIndex(t *testing.T) {
	s := New(10, 4)
	feed(s, "L0\r\nL1\r\nL2\r\nL3")
	sn := feed(s, "\x1b[H\x1bM") // RI at top scrolls down
	wantLines(t, sn, "", "L0", "L1", "L2")
	// within region
	s = New(10, 4)
	feed(s, "L0\r\nL1\r\nL2\r\nL3\x1b[2;3r\x1b[2;1H")
	sn = feed(s, "\x1bM")
	wantLines(t, sn, "L0", "", "L1", "L3")
}

func TestConfWideChars(t *testing.T) {
	s := New(10, 3)
	sn := feed(s, "a世b")
	wantLines(t, sn, "a世b")
	wantCursor(t, sn, 4, 0)

	s = New(10, 3)
	sn = feed(s, "世界")
	wantLines(t, sn, "世界")
	wantCursor(t, sn, 4, 0)

	// overwrite half of a wide char with narrow text: neighbours intact
	s = New(10, 3)
	feed(s, "x世y\x1b[1;2HZ")
	sn = s.Snapshot()
	if sn.Lines[0] != "xZy" && sn.Lines[0] != "xZ y" {
		t.Fatalf("overwrite wide: %q", sn.Lines[0])
	}

	// wide char at the last column wraps
	s = New(5, 3)
	sn = feed(s, "abcd世")
	wantLines(t, sn, "abcd", "世")
	wantCursor(t, sn, 2, 1)

	// exactly fitting wide char at the end of line
	s = New(5, 3)
	sn = feed(s, "abc世")
	wantLines(t, sn, "abc世")
}

func TestConfCombining(t *testing.T) {
	s := New(10, 2)
	sn := feed(s, "éx")
	wantLines(t, sn, "éx")
	wantCursor(t, sn, 2, 0)
	s = New(10, 2)
	sn = feed(s, "é")
	wantCursor(t, sn, 1, 0)
	if sn.Lines[0] != "é" {
		t.Fatalf("%q", sn.Lines[0])
	}
}

func TestConfEraseInLineAndDisplay(t *testing.T) {
	s := New(10, 3)
	feed(s, "abcdefgh\r\nijklmnop\r\nqrstuv")
	sn := feed(s, "\x1b[1;4H\x1b[K")
	wantLines(t, sn, "abc", "ijklmnop", "qrstuv")
	sn = feed(s, "\x1b[2;4H\x1b[1K")
	wantLines(t, sn, "abc", "    mnop", "qrstuv")
	sn = feed(s, "\x1b[3;1H\x1b[2K")
	wantLines(t, sn, "abc", "    mnop")
	sn = feed(s, "\x1b[2;6H\x1b[J")
	wantLines(t, sn, "abc", "    m")
	sn = feed(s, "\x1b[1;2H\x1b[1J")
	wantLines(t, sn, "  c", "    m")
	sn = feed(s, "[2;3H[1J")
	wantLines(t, sn, "", "    m")
}

func TestConfTabs(t *testing.T) {
	s := New(20, 2)
	sn := feed(s, "a\tb\tc")
	wantLines(t, sn, "a"+spaces(7)+"b"+spaces(7)+"c")
	wantCursor(t, sn, 17, 0)
}

func spaces(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = ' '
	}
	return string(b)
}

func TestConfAutowrap(t *testing.T) {
	s := New(5, 3)
	sn := feed(s, "abcdefg")
	wantLines(t, sn, "abcde", "fg")
	wantCursor(t, sn, 2, 1)

	// DECAWM off: last column overwritten, no wrap
	s = New(5, 3)
	sn = feed(s, "\x1b[?7labcdefg")
	wantLines(t, sn, "abcdg")
	wantCursor(t, sn, 4, 0)
	// DECAWM back on
	sn = feed(s, "\x1b[?7h\x1b[2;1Hxyzuvw")
	wantLines(t, sn, "abcdg", "xyzuv", "w")
}

func TestConfSnapshotShape(t *testing.T) {
	s := New(8, 4)
	sn := feed(s, "a   \r\n   b   \x1b[1;1H")
	if len(sn.Lines) != 4 {
		t.Fatalf("%d lines", len(sn.Lines))
	}
	for i, l := range sn.Lines {
		if l != "" && l[len(l)-1] == ' ' {
			t.Fatalf("line %d not trimmed: %q", i, l)
		}
	}
	wantLines(t, sn, "a", "   b")
}
