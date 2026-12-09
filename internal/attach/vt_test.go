package attach

import (
	"os"
	"testing"
)

func TestVTModes(t *testing.T) {
	// existing bits are preserved; flags are added; idempotent.
	in := uint32(0x0001 | 0x0080)
	if got := vtInputMode(in); got != in|0x200 || vtInputMode(got) != got {
		t.Fatalf("input %#x", got)
	}
	out := uint32(0x0001 | 0x0002)
	want := out | 0x4 | 0x8
	if got := vtOutputMode(out); got != want || vtOutputMode(got) != got {
		t.Fatalf("output %#x", got)
	}
}

func TestEnableVTOnNonConsoleIsHarmless(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "x")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	restore := enableVT(f, f)
	restore()
	restore() // idempotent
}
