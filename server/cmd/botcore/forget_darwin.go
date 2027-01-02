package main

import (
	"os"

	"golang.org/x/sys/unix"
)

// fread is FREAD of sys/fcntl.h: what was typed, and not what is still to be shown.
const fread = 1

// forgetTyped drops what was typed in the terminal and not read yet, also a line
// that has no end yet.
func forgetTyped() { _ = unix.IoctlSetPointerInt(int(os.Stdin.Fd()), unix.TIOCFLUSH, fread) }
