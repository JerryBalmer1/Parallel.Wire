package attach

// Windows console mode flags (see SetConsoleMode). The arithmetic is kept
// platform independent so it can be unit tested anywhere.
const (
	enableVirtualTerminalInput      uint32 = 0x0200
	enableVirtualTerminalProcessing uint32 = 0x0004
	disableNewlineAutoReturn        uint32 = 0x0008
)

// vtInputMode returns the console input mode with VT input sequences enabled
// (arrow keys etc. arrive as ANSI escape sequences, as on a unix tty).
func vtInputMode(m uint32) uint32 { return m | enableVirtualTerminalInput }

// vtOutputMode returns the console output mode with VT output processing
// enabled and "\n" no longer implying "\r" (the pty already emits "\r\n").
func vtOutputMode(m uint32) uint32 {
	return m | enableVirtualTerminalProcessing | disableNewlineAutoReturn
}
