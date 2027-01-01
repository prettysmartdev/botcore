//go:build unix

package cli

import (
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const canRun = true

// ownGroup gives the command a process group of its own, which everything that it
// starts is in too, unless that leaves on purpose.
func ownGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }

// groupAlive reports whether a process of the command's group is left.
func groupAlive(cmd *exec.Cmd) bool { return alive(cmd.Process.Pid) }

func alive(group int) bool { return syscall.Kill(-group, 0) == nil }

func interruptGroup(cmd *exec.Cmd) { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGINT) }

func killGroup(cmd *exec.Cmd) { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }

// guard starts a small process that stops the command's group if botcore ends
// without doing so: when it is killed, or when its terminal closes. Nothing else
// would, because the group is not the terminal's. self is the botcore binary. The
// guard holds one end of a pipe, which the system closes with botcore. dismiss
// tells it that the group is gone, so that it never sends a signal to the number
// of a group that may be another program's by then.
func guard(self string, cmd *exec.Cmd) (dismiss func()) {
	read, write, err := os.Pipe()
	if err != nil {
		return func() {}
	}
	g := exec.Command(self, guardCommand, strconv.Itoa(cmd.Process.Pid), runGrace.String())
	g.Stdin = read
	ownGroup(g)
	err = g.Start()
	_ = read.Close()
	if err != nil {
		_ = write.Close()
		return func() {}
	}
	go func() { _ = g.Wait() }()
	return sync.OnceFunc(func() {
		_, _ = write.Write([]byte{1})
		_ = write.Close()
	})
}

// guarding is the guard: it waits until botcore is gone, and then stops the group
// as botcore would have.
func guarding(in io.Reader, args []string) int {
	group, err := strconv.Atoi(args[0])
	grace, err2 := time.ParseDuration(args[1])
	if err != nil || err2 != nil || group <= 1 {
		return 2
	}
	signal.Ignore(syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	// A byte says that the group is gone. The end without one says that botcore is.
	if n, _ := io.Copy(io.Discard, in); n > 0 || !alive(group) {
		return 0
	}
	_ = syscall.Kill(-group, syscall.SIGINT)
	for end := time.Now().Add(grace); alive(group); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			_ = syscall.Kill(-group, syscall.SIGKILL)
			break
		}
	}
	return 0
}
