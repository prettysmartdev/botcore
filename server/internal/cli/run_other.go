//go:build !unix

package cli

import (
	"io"
	"os/exec"
)

// "botcore dev --run" is not for this system: see run_unix.go.
const canRun = false

func ownGroup(*exec.Cmd)             {}
func groupAlive(*exec.Cmd) bool      { return false }
func interruptGroup(*exec.Cmd)       {}
func killGroup(cmd *exec.Cmd)        { _ = cmd.Process.Kill() }
func guard(string, *exec.Cmd) func() { return func() {} }

func guarding(io.Reader, []string) int { return 2 }
