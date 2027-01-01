//go:build unix

package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// proc is a program that the demo starts, kills and starts again. Its log goes
// on in the same file. It is the proc of the kill tests, which is a part of
// those tests and can't be had from here.
type proc struct {
	name string
	path string
	args []string
	env  []string
	dir  string
	log  string
	// bare gives the program nothing of the demo's environment but PATH.
	bare bool

	mu    sync.Mutex
	cmd   *exec.Cmd
	stdin io.Closer     // a helper ends when this closes
	ended chan struct{} // closed when the process is gone
}

// environ is the demo's environment without what botcore reads: it refuses a
// setting that it doesn't know.
func environ() []string {
	return slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "BOTCORE_") })
}

func (p *proc) start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	defer f.Close()
	cmd := exec.Command(p.path, p.args...)
	cmd.Env, cmd.Dir = append(environ(), p.env...), p.dir
	if p.bare {
		cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, p.env...)
	}
	cmd.Stdout, cmd.Stderr = f, f
	// The other end of this closes when the demo ends, however it does, and the
	// helpers that read it end then.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	ended := make(chan struct{})
	p.cmd, p.stdin, p.ended = cmd, stdin, ended
	go func() {
		_ = cmd.Wait()
		close(ended)
	}()
	return nil
}

// pid is the process's number, or 0 if it was never started.
func (p *proc) pid() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// kill ends the process with SIGKILL, and returns when it is gone. It does
// nothing if the process has ended.
func (p *proc) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		<-p.ended
	}
}

// crash is a kill that has to find the process alive: the demo may not call an
// end a kill that the process came to by itself.
func (p *proc) crash() error {
	if !p.running() {
		return fmt.Errorf("%s had ended by itself before the kill (see %s)", p.name, p.log)
	}
	p.kill()
	return nil
}

// signal sends a signal to the process, which has to run.
func (p *proc) signal(s os.Signal) error {
	if !p.running() {
		return fmt.Errorf("%s had ended by itself (see %s)", p.name, p.log)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmd.Process.Signal(s)
}

// stop lets a helper end by itself, and kills it if it takes too long.
func (p *proc) stop(wait time.Duration) {
	p.mu.Lock()
	if p.cmd != nil {
		_ = p.stdin.Close()
		select {
		case <-p.ended:
		case <-time.After(wait):
		}
	}
	p.mu.Unlock()
	p.kill()
}

// term tells the process to end, as a system does that stops a service, and
// kills it if it takes too long.
func (p *proc) term(wait time.Duration) {
	p.mu.Lock()
	if p.cmd != nil {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.ended:
		case <-time.After(wait):
		}
	}
	p.mu.Unlock()
	p.kill()
}

func (p *proc) running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return false
	}
	select {
	case <-p.ended:
		return false
	default:
		return true
	}
}

func (p *proc) said(what string) bool {
	b, _ := os.ReadFile(p.log)
	return strings.Contains(string(b), what)
}
