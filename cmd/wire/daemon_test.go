package main

import (
	"runtime"
	"testing"
)

func TestDaemonLocalTransportRefusedOffLinux(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("local transport is valid on linux")
	}
	if got := runDaemon([]string{"--transport", "local", "--socket", "x", "--state-dir", t.TempDir()}); got != 2 {
		t.Fatalf("exit %d, want 2", got)
	}
}
