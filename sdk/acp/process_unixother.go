//go:build unix && !linux

package acp

import "syscall"

// sysProcAttr puts the agent in a group of its own.
func sysProcAttr() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }

func keepThread() (release func()) { return func() {} }
