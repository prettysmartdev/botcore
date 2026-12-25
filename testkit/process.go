//go:build unix

package testkit

import (
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Process is a program that a test runs.
type Process struct {
	cmd   *exec.Cmd
	log   string
	from  int64          // where in the log this process begins
	stdin io.WriteCloser // held open for as long as the process runs
	dead  chan struct{}

	mu   sync.Mutex
	gone bool // its process id may be somebody else's now
}

// running are the processes of all tests, for the end by a signal.
var running struct {
	once sync.Once
	sync.Mutex
	all map[*Process]bool
}

// Start starts a program that writes to the end of the file log, unless its output
// goes elsewhere. The test kills it when it ends.
//
// The program is a process group of its own, so that what it starts dies with it.
// Therefore it doesn't get the signal of a Ctrl-C. This process kills it then. For
// when this one is killed itself, the program gets a standard input that nothing
// is written to and that ends with this process. A runner that must not outlive its
// test ends when that does.
func Start(t testing.TB, cmd *exec.Cmd, log string) (*Process, error) {
	f, err := os.OpenFile(log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close() // the program has its own by then
	p := &Process{cmd: cmd, log: log, dead: make(chan struct{})}
	if p.from, err = f.Seek(0, io.SeekEnd); err != nil {
		return nil, err
	}
	if cmd.Stdout == nil {
		cmd.Stdout = f
	}
	cmd.Stderr = f
	if cmd.Stdin == nil {
		if p.stdin, err = cmd.StdinPipe(); err != nil {
			return nil, err
		}
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	running.once.Do(killOnSignal)
	// Under the lock, so that a signal finds each process that was started.
	running.Lock()
	defer running.Unlock()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	if running.all == nil {
		running.all = map[*Process]bool{}
	}
	running.all[p] = true
	go p.wait()
	t.Cleanup(p.Kill)
	return p, nil
}

func (p *Process) wait() {
	_ = p.cmd.Wait()
	p.killGroup() // what it has started and left
	p.mu.Lock()
	p.gone = true
	p.mu.Unlock()
	running.Lock()
	delete(running.all, p)
	running.Unlock()
	close(p.dead)
}

// killOnSignal has SIGINT and SIGTERM kill the processes, and then end this one as
// they would have.
func killOnSignal() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		got := <-c
		running.Lock() // for good: nothing is started any more
		for p := range running.all {
			p.killGroup()
		}
		signal.Reset(syscall.SIGINT, syscall.SIGTERM)
		_ = syscall.Kill(os.Getpid(), got.(syscall.Signal))
	}()
}

func (p *Process) killGroup() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.gone {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	}
}

// Signal sends a signal to the process, and not to what it has started.
func (p *Process) Signal(s syscall.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.gone {
		_ = p.cmd.Process.Signal(s)
	}
}

// Dead is closed when the process has ended.
func (p *Process) Dead() <-chan struct{} { return p.dead }

// Code is the exit code of a process that has ended, -1 if a signal ended it.
func (p *Process) Code() int { return p.cmd.ProcessState.ExitCode() }

// Killed reports whether a process that has ended was killed with SIGKILL.
func (p *Process) Killed() bool {
	s, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && s.Signaled() && s.Signal() == syscall.SIGKILL
}

// Kill ends the process the way a crash does, and waits until it is gone.
func (p *Process) Kill() {
	p.killGroup()
	<-p.dead
}

// Terminate asks the process to end, as a deploy does, and waits until it has.
// False if it goes on.
func (p *Process) Terminate() bool {
	p.Signal(syscall.SIGTERM)
	return p.Wait(time.Minute)
}

// Wait waits until the process ends by itself. False if it goes on after limit.
func (p *Process) Wait(limit time.Duration) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-p.dead:
		return true
	case <-timer.C:
		return false
	}
}

// Said is what the process has written to its log so far. If others write to the
// same file, it has their text too.
func (p *Process) Said() string {
	b, _ := os.ReadFile(p.log)
	return string(b[min(p.from, int64(len(b))):])
}

// Await waits until the process has written text to its log. False if it ends
// without that, or if it goes on without it for as long as limit.
func (p *Process) Await(text string, limit time.Duration) bool {
	for deadline := time.Now().Add(limit); ; {
		// Asked first, so that what it says last still counts.
		ended := p.Wait(10 * time.Millisecond)
		if strings.Contains(p.Said(), text) {
			return true
		}
		if ended || time.Now().After(deadline) {
			return false
		}
	}
}

// ShowLog adds the end of a log to what the test says.
func ShowLog(t testing.TB, log string) {
	b, _ := os.ReadFile(log)
	t.Logf("---- %s (tail)\n%s", filepath.Base(log), b[max(0, len(b)-6000):])
}
