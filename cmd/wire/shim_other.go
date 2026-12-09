//go:build !linux

package main

import (
	"fmt"
	"os"
)

func runShim(args []string) int {
	fmt.Fprintln(os.Stderr, "wire shim: linux only")
	return 2
}
