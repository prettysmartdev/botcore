//go:build unix

package daemontest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// A Report is what an agent that is a process of its own tells the stand-in. It
// writes each as a line of JSON to its standard output. One of the fields is
// set, except that Summary goes with Activity.
type Report struct {
	Output   string `json:"output,omitempty"`
	Activity string `json:"activity,omitempty"`
	Summary  string `json:"summary,omitempty"`
	Message  string `json:"message,omitempty"`
	Commit   string `json:"commit,omitempty"`
	// Files is what the session's clone holds from now on, as with Run.Write.
	// It is a pointer because a clone can become empty.
	Files *string `json:"files,omitempty"`
}

// Process makes an Agent of a real process. The process is the leader of a
// process group of its own, and the group is the sandbox: when it is stopped,
// the whole group is killed. The agent ends when nothing of the group is left.
//
// command is called for each sandbox. The command's output must not be set.
// Its standard output is read as Reports, and its standard error goes to the
// command's log as it is.
func Process(command func(run *Run) (*exec.Cmd, error)) Agent {
	return func(ctx context.Context, run *Run) error {
		cmd, err := command(run)
		if err != nil {
			return err
		}
		if cmd.SysProcAttr == nil {
			cmd.SysProcAttr = &syscall.SysProcAttr{}
		}
		cmd.SysProcAttr.Setpgid = true
		out, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		errs, err := cmd.StderrPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		group := cmd.Process.Pid
		undo := context.AfterFunc(ctx, func() { KillGroup(group) })
		var reading sync.WaitGroup
		reading.Go(func() { lines(errs, func(b []byte) { run.Stderr(string(b)) }) })
		reading.Go(func() { lines(out, func(b []byte) { run.report(b) }) })
		reading.Wait()
		err = cmd.Wait()
		undo()
		// What the leader left behind goes with the sandbox.
		KillGroup(group)
		for limit := time.Now().Add(stopLimit); GroupAlive(group); time.Sleep(time.Millisecond) {
			if time.Now().After(limit) {
				return errors.New("the agent's processes could not be killed")
			}
		}
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case killed(cmd.ProcessState):
			// awman gives the exit code that a container has then.
			return fmt.Errorf("the agent in %s exited with status 137", cmd.Dir)
		case err != nil:
			return fmt.Errorf("the agent in %s ended: %w", cmd.Dir, err)
		}
		return nil
	}
}

// killed reports whether a process was ended by SIGKILL.
func killed(p *os.ProcessState) bool {
	status, ok := p.Sys().(syscall.WaitStatus)
	return ok && status.Signaled() && status.Signal() == syscall.SIGKILL
}

func lines(r io.Reader, fn func([]byte)) {
	s := bufio.NewScanner(r)
	s.Buffer(nil, 1<<20)
	for s.Scan() {
		fn(s.Bytes())
	}
	_, _ = io.Copy(io.Discard, r) // after a line that is too long
}

func (r *Run) report(line []byte) {
	var in Report
	if err := json.Unmarshal(line, &in); err != nil {
		r.Output(string(line))
		return
	}
	switch {
	case in.Output != "":
		r.Output(in.Output)
	case in.Activity != "":
		r.Activity(in.Activity, in.Summary)
	case in.Message != "":
		r.Message(in.Message)
	case in.Commit != "":
		r.Commit(in.Commit)
	case in.Files != nil:
		_ = r.Write(*in.Files) // what comes after the sandbox's end is lost
	}
}

// KillGroup kills every process of a group, as SIGKILL does. It does nothing if
// there is none.
func KillGroup(group int) { _ = syscall.Kill(-group, syscall.SIGKILL) }

// GroupAlive reports whether a process of the group can still do something. One
// that has ended and that nobody has waited for yet can't.
func GroupAlive(group int) bool {
	if errors.Is(syscall.Kill(-group, 0), syscall.ESRCH) {
		return false
	}
	if runtime.GOOS != "linux" {
		return true
	}
	// The leader is there in most cases, and then the others don't matter.
	if works(filepath.Join("/proc", strconv.Itoa(group), "stat"), group) {
		return true
	}
	stats, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, stat := range stats {
		if works(stat, group) {
			return true
		}
	}
	return false
}

// works reports whether a process, by its stat file, is of the group and has
// not ended.
func works(stat string, group int) bool {
	data, err := os.ReadFile(stat)
	if err != nil {
		return false
	}
	// The name is in parentheses and can hold anything. The state, the parent
	// and the group come after it.
	fields := bytes.Fields(data[bytes.LastIndexByte(data, ')')+1:])
	return len(fields) > 2 && string(fields[2]) == strconv.Itoa(group) &&
		string(fields[0]) != "Z" && string(fields[0]) != "X"
}
