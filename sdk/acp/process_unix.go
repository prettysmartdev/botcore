//go:build unix

package acp

import (
	"os"
	"syscall"
)

// signalGroup signals the process and everything in its group. It is fine if
// there is nothing left to signal.
func signalGroup(p *os.Process, kill bool) {
	sig := syscall.SIGTERM
	if kill {
		sig = syscall.SIGKILL
	}
	_ = syscall.Kill(-p.Pid, sig)
}
