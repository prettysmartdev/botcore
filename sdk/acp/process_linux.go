package acp

import (
	"runtime"
	"syscall"
)

// sysProcAttr puts the agent in a group of its own, and has the system kill it
// if the runner dies: its thread may soon belong to another runner.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

// keepThread holds on to the system thread that starts the agent. The system
// takes the end of that thread, and not of the program, for the parent's death.
func keepThread() (release func()) {
	runtime.LockOSThread()
	return runtime.UnlockOSThread
}
