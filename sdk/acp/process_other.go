//go:build !unix

package acp

import (
	"os"
	"syscall"
)

func sysProcAttr() *syscall.SysProcAttr { return nil }

func keepThread() (release func()) { return func() {} }

// signalGroup can only kill the process itself here.
func signalGroup(p *os.Process, _ bool) { _ = p.Kill() }
