package acp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// stopWait is how long the agent gets to end by itself, first after its
	// input was closed and then after it was asked to.
	stopWait = 2 * time.Second
	// drainWait is how long the output of an agent that ended is still read.
	// Something the agent started may hold it open.
	drainWait = 500 * time.Millisecond
	// maxLogLine cuts a line of the agent's stderr.
	maxLogLine = 4 << 10
)

// process is a running agent and everything it started.
type process struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *os.File
	broken atomic.Bool   // its input is closed or broken
	exited chan struct{} // closed when the process has ended
	err    error         // how it ended, to read after exited
}

func startProcess(command, env []string, dir string, log *slog.Logger) (*process, error) {
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Dir, cmd.Env = dir, env
	cmd.SysProcAttr = sysProcAttr()
	cmd.Stderr = &lineLogger{log: log}
	cmd.WaitDelay = drainWait // for stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	// Not StdoutPipe: Wait would close it before everything is read.
	r, w, err := os.Pipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}
	cmd.Stdout = w
	p := &process{cmd: cmd, stdin: stdin, stdout: r, exited: make(chan struct{})}

	started := make(chan error, 1)
	go func() {
		defer keepThread()()
		err := cmd.Start()
		w.Close()
		started <- err
		if err != nil {
			return
		}
		if p.err = cmd.Wait(); errors.Is(p.err, exec.ErrWaitDelay) {
			p.err = nil // it ended well, and something it started held stderr open
		}
		// What the agent started must not carry on without it.
		p.kill()
		close(p.exited)
		time.AfterFunc(drainWait, func() { r.Close() })
	}()
	if err := <-started; err != nil {
		stdin.Close()
		r.Close()
		return nil, err
	}
	return p, nil
}

// Write sends to the agent's input. An agent that can't be written to is of no
// use any more, so a failure ends it.
func (p *process) Write(b []byte) (int, error) {
	n, err := p.stdin.Write(b)
	if err != nil {
		p.broken.Store(true)
		p.kill()
	}
	return n, err
}

func (p *process) kill() {
	select {
	case <-p.exited: // its id may belong to something else by now
	default:
		signalGroup(p.cmd.Process, true)
	}
}

// close ends the process, gently first. It returns in a bounded time.
func (p *process) close() {
	p.stdin.Close()
	if p.waitExit(stopWait) {
		return
	}
	signalGroup(p.cmd.Process, false)
	if p.waitExit(stopWait) {
		return
	}
	p.kill()
	p.waitExit(stopWait)
}

func (p *process) waitExit(d time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	select {
	case <-p.exited:
		return true
	case <-ctx.Done():
		return false
	}
}

// state says how the process ended.
func (p *process) state() string {
	if !p.waitExit(stopWait) {
		return "it closed its output but still runs"
	}
	if p.err != nil {
		return p.err.Error()
	}
	return "exit status 0"
}

// lineLogger logs what the agent writes to stderr, line by line.
type lineLogger struct {
	log *slog.Logger
	mu  sync.Mutex
	buf []byte
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p...)
	for {
		i := bytes.IndexByte(l.buf, '\n')
		if i < 0 && len(l.buf) < maxLogLine {
			return len(p), nil
		}
		line, rest := l.buf, []byte(nil)
		if i >= 0 {
			line, rest = l.buf[:i], l.buf[i+1:]
		}
		if line = bytes.TrimSpace(line); len(line) > maxLogLine {
			line = append(line[:maxLogLine:maxLogLine], "..."...)
		}
		if len(line) > 0 {
			l.log.Info("agent stderr", "line", fmt.Sprintf("%s", line))
		}
		l.buf = append([]byte(nil), rest...)
	}
}

// signalGroup signals the process and everything in its group. It is fine if
// there is nothing left to signal.
func signalGroup(p *os.Process, kill bool) {
	sig := syscall.SIGTERM
	if kill {
		sig = syscall.SIGKILL
	}
	_ = syscall.Kill(-p.Pid, sig)
}
