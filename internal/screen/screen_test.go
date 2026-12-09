package screen

import (
	"strings"
	"sync"
	"testing"
)

func TestHelloWorld(t *testing.T) {
	s := New(20, 5)
	s.Write([]byte("hello\r\nworld"))
	sn := s.Snapshot()
	if sn.Cols != 20 || sn.Rows != 5 || len(sn.Lines) != 5 {
		t.Fatalf("%+v", sn)
	}
	if sn.Lines[0] != "hello" || sn.Lines[1] != "world" || sn.Lines[2] != "" {
		t.Fatalf("lines %q", sn.Lines)
	}
	if sn.CursorX != 5 || sn.CursorY != 1 {
		t.Fatalf("cursor %d,%d", sn.CursorX, sn.CursorY)
	}
}

func TestColorsAndCursorMoves(t *testing.T) {
	s := New(20, 5)
	s.Write([]byte("\x1b[31mred\x1b[0m \x1b[1;32mgreen\x1b[0m"))
	s.Write([]byte("\x1b[3;5HX"))
	s.Write([]byte("\x1b[2;1HAB\x1b[1D_"))
	sn := s.Snapshot()
	if sn.Lines[0] != "red green" {
		t.Fatalf("%q", sn.Lines)
	}
	if sn.Lines[2] != "    X" {
		t.Fatalf("%q", sn.Lines)
	}
	if sn.Lines[1] != "A_" {
		t.Fatalf("%q", sn.Lines)
	}
	if sn.CursorX != 2 || sn.CursorY != 1 {
		// after "_" written at col 1, cursor at col 2
		t.Fatalf("cursor %d,%d", sn.CursorX, sn.CursorY)
	}
}

func TestClearScreen(t *testing.T) {
	s := New(20, 5)
	s.Write([]byte("junk\r\nmore"))
	s.Write([]byte("\x1b[2J\x1b[Hfresh"))
	sn := s.Snapshot()
	if sn.Lines[0] != "fresh" || sn.Lines[1] != "" {
		t.Fatalf("%q", sn.Lines)
	}
	if sn.CursorX != 5 || sn.CursorY != 0 {
		t.Fatalf("cursor %d,%d", sn.CursorX, sn.CursorY)
	}
}

func TestResize(t *testing.T) {
	s := New(10, 3)
	s.Write([]byte("abc"))
	s.Resize(30, 8)
	sn := s.Snapshot()
	if sn.Cols != 30 || sn.Rows != 8 || len(sn.Lines) != 8 {
		t.Fatalf("%+v", sn)
	}
	if !strings.HasPrefix(sn.Lines[0], "abc") {
		t.Fatalf("%q", sn.Lines)
	}
	s.Resize(0, 0) // ignored
	if s.Snapshot().Cols != 30 {
		t.Fatal("bad resize applied")
	}
}

func TestQueryDoesNotBlockAndWide(t *testing.T) {
	s := New(10, 2)
	for i := 0; i < 1000; i++ {
		s.Write([]byte("\x1b[6n"))
	}
	s.Write([]byte("\x1b[2J\x1b[H界a"))
	if got := s.Snapshot().Lines[0]; got != "界a" {
		t.Fatalf("%q", got)
	}
}

func TestConcurrent(t *testing.T) {
	s := New(40, 10)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			s.Write([]byte("line of text\r\n"))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			s.Snapshot()
			if i%100 == 0 {
				s.Resize(40+i/100, 10)
			}
		}
	}()
	wg.Wait()
}
