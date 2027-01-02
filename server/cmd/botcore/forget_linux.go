package main

import (
	"os"

	"golang.org/x/sys/unix"
)

// forgetTyped drops what was typed in the terminal and not read yet, also a line
// that has no end yet.
func forgetTyped() { _ = unix.IoctlSetInt(int(os.Stdin.Fd()), unix.TCFLSH, unix.TCIFLUSH) }
