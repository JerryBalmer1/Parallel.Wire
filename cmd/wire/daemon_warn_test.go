package main

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jerrybalmer1/parallel.wire/internal/api"
)

func TestWarnIfDirNotCreated(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	sock := filepath.Join(os.TempDir(), "somedir", "w.sock")

	warnIfDirNotCreated(logger, sock, true)
	if buf.Len() != 0 {
		t.Fatalf("created=true must log nothing, got %q", buf.String())
	}
	warnIfDirNotCreated(logger, sock, false)
	out := buf.String()
	if !strings.Contains(out, "socket directory was not created by the daemon") {
		t.Fatalf("missing warning: %q", out)
	}
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "somedir") {
		t.Fatalf("warning lacks level or dir: %q", out)
	}
}

// ListenDir's created result feeds the helper: a pre-existing directory warns,
// a directory ListenDir makes itself does not.
func TestWarnFromListenDir(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	existing := t.TempDir()
	sock := filepath.Join(existing, "w.sock")
	ln, created, err := api.ListenDir(sock)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	if created {
		t.Fatal("pre-existing dir reported created")
	}
	warnIfDirNotCreated(logger, sock, created)
	if !strings.Contains(buf.String(), "was not created by the daemon") || !strings.Contains(buf.String(), "dir=") {
		t.Fatalf("expected warning, got %q", buf.String())
	}

	buf.Reset()
	sock2 := filepath.Join(t.TempDir(), "fresh", "w.sock")
	ln2, created, err := api.ListenDir(sock2)
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	if !created {
		t.Fatal("fresh dir not reported created")
	}
	warnIfDirNotCreated(logger, sock2, created)
	if buf.Len() != 0 {
		t.Fatalf("unexpected log: %q", buf.String())
	}
}
