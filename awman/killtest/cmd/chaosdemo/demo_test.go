//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// faultVariable has the test binary be the demo, with something added that the
// demo must find: see faults.
const faultVariable = "CHAOSDEMO_TEST_AS"

// faults are what the tests add to a run that is otherwise good. Each is one of
// the three things that the demo is there to find, and "none" is a good run.
var faults = map[string]func(*options){
	"none": func(*options) {},
	// An action of the job reaches the ledger again, as it would if a runner or
	// awman had run a call for the second time.
	"repeated action": func(o *options) {
		o.atTheEnd = func(d *demo) error {
			res, err := http.PostForm(d.w.ledger()+"/act", url.Values{"id": {"runner/1"}})
			if err == nil {
				res.Body.Close()
			}
			return err
		}
	},
	// botcore's log has the end of a turn twice.
	"turn ends twice": func(o *options) {
		o.seen = func(events []core.Event) []core.Event {
			var out []core.Event
			for _, e := range events {
				out = append(out, e)
				if e.Type == "turn.ended" && len(out) > 0 && strings.Contains(string(e.Data), "lost its runner") {
					out = append(out, e)
				}
			}
			return out
		}
	},
	// A sandbox outlives the demo: a group of processes that the ledger knows as
	// an agent, as it knows every agent of the stand-in.
	"sandbox left": func(o *options) {
		o.atTheEnd = func(d *demo) error {
			left := exec.Command("sleep", "20") // it outlives the demo, and not by much
			left.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := left.Start(); err != nil {
				return err
			}
			res, err := http.PostForm(d.w.ledger()+"/start", url.Values{"id": {"left behind"}, "pid": {strconv.Itoa(left.Process.Pid)}})
			if err == nil {
				res.Body.Close()
			}
			return err
		}
	},
}

func TestMain(m *testing.M) {
	// The demo starts itself as the ledger and as the retry loop.
	if len(os.Args) > 1 && (os.Args[1] == "ledger" || os.Args[1] == "retry") {
		os.Exit(exitCode(os.Args[1:], options{}))
	}
	if name := os.Getenv(faultVariable); name != "" {
		var o options
		faults[name](&o)
		os.Exit(exitCode(os.Args[1:], o))
	}
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}

var (
	buildOnce sync.Once
	buildDir  string
	buildErr  error
)

// programs builds what the demo starts besides itself, once, as the kill tests
// do, and returns the directory.
func programs(t *testing.T) string {
	t.Helper()
	const server, killtest = "../../../../server", "../.."
	if _, err := os.Stat(filepath.Join(server, "go.mod")); err != nil {
		t.Skipf("the demo needs botcore's own module beside this one: %v", err)
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skipf("the test builds programs: %v", err)
	}
	buildOnce.Do(func() {
		if buildDir, buildErr = os.MkdirTemp("", "botcore-chaosdemo-"); buildErr != nil {
			return
		}
		for _, b := range []struct{ name, dir, pkg string }{
			{"botcore", server, "./cmd/botcore"},
			{"runner", killtest, "./cmd/runner"},
			{"fakeawman", killtest, "./cmd/fakeawman"},
			{"fakeagent", killtest, "./cmd/fakeagent"},
		} {
			cmd := exec.Command("go", "build", "-o", filepath.Join(buildDir, b.name), b.pkg)
			cmd.Dir = b.dir
			if out, err := cmd.CombinedOutput(); err != nil {
				buildErr = fmt.Errorf("building %s: %v\n%s", b.name, err, out)
				return
			}
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return buildDir
}

// demoRun runs the demo with the stand-ins as a program of its own, and returns
// what it printed and how it ended.
func demoRun(t *testing.T, fault string, args ...string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-mode", "standin", "-bin", programs(t)}, args...)...)
	cmd.Env = append(os.Environ(), faultVariable+"="+fault)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	if _, exited := err.(*exec.ExitError); err != nil && !exited {
		t.Fatalf("%v\n%s", err, out.String())
	}
	// A demo that failed keeps its logs, and says where.
	if _, dir, kept := strings.Cut(out.String(), "The logs are kept: "); kept {
		if dir, _, _ = strings.Cut(dir, "\n"); strings.HasPrefix(dir, "/tmp/bcd") {
			_ = os.RemoveAll(dir)
		}
	}
	return out.String(), cmd.ProcessState.ExitCode()
}

// TestDemo runs the demo as `make chaos-demo` does where there is no KVM. The
// job's actions reach the ledger once at most, and the retry loop repeats one
// for each kill.
func TestDemo(t *testing.T) {
	t.Parallel()
	out, code := demoRun(t, "none")
	t.Log(out)
	if code != 0 {
		t.Fatalf("the demo ended with %d", code)
	}
	first, _, _ := strings.Cut(out, "\n")
	if !strings.Contains(first, "STAND-INS") {
		t.Errorf("the first line doesn't say that the stand-ins are used: %s", first)
	}
	for _, want := range []string{
		"the sandbox dies (SIGKILL", "the runner dies (SIGKILL", "botcore dies (SIGKILL",
		"awman is not killed.", "Not shown: a kill of awman.",
		"sandbox/2 reached the ledger from the retry loop, FOR THE SECOND TIME",
		"runner/2 reached the ledger from the retry loop, FOR THE SECOND TIME",
		"botcore/2 reached the ledger from the retry loop, FOR THE SECOND TIME",
		"the turn sandbox is failed", "the turn runner is failed", "the turn last is done",
		"0 of them more than once.", "actions reached the ledger, 3 of them more than once.",
		"The sandboxes:  none is running.", "The job kept its promise",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the output lacks %q", want)
		}
	}
	if strings.Contains(out, "from the job, FOR THE") {
		t.Error("an action of the job arrived twice")
	}
	// A cut-off call is never done: the second action of a turn that failed is
	// unknown, and so are those after it.
	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		if len(fields) < 4 || !(strings.HasPrefix(fields[0], "sandbox/") || strings.HasPrefix(fields[0], "runner/")) || strings.HasSuffix(fields[0], "/1") {
			continue
		}
		if !strings.Contains(line, "unknown: its turn was cut off") {
			t.Errorf("an action of a turn that was cut off is not unknown: %s", line)
		}
	}
}

// TestDemoFails has the demo find each thing that it is there to find, and end
// with an error.
func TestDemoFails(t *testing.T) {
	for fault, want := range map[string]string{
		"repeated action": "the action runner/1 of the job reached the ledger 2 times",
		"turn ends twice": "the turn runner ended 2 times",
		"sandbox left":    "a sandbox is still running: the process group ",
	} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			out, code := demoRun(t, fault)
			if code != 1 || !strings.Contains(out, "THE DEMO FAILED") || !strings.Contains(out, want) || strings.Contains(out, "kept its promise") {
				t.Errorf("the demo ended with %d, and should have ended with 1 and said %q:\n%s", code, want, out)
			}
		})
	}
}

// TestStopped stops the demo while a turn runs, as Ctrl-C does. It then leaves
// neither files nor processes, and is no success.
func TestStopped(t *testing.T) {
	t.Parallel()
	cmd := exec.Command(os.Args[0], "-mode", "standin", "-bin", programs(t))
	cmd.Env = append(os.Environ(), faultVariable+"=none")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var said bytes.Buffer
	cmd.Stderr = &said
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer time.AfterFunc(2*time.Minute, func() { _ = cmd.Process.Kill() }).Stop()
	var all strings.Builder
	for lines := bufio.NewScanner(out); lines.Scan(); {
		fmt.Fprintln(&all, lines.Text())
		if strings.Contains(lines.Text(), "the runner dies (SIGKILL") {
			_ = cmd.Process.Signal(os.Interrupt)
		}
	}
	_ = cmd.Wait()
	if cmd.ProcessState.ExitCode() != 1 || !strings.Contains(all.String(), "The demo was stopped") || strings.Contains(all.String(), "kept") ||
		!strings.Contains(said.String(), "stopped before its end") {
		t.Errorf("the demo ended with %d:\n%s%s", cmd.ProcessState.ExitCode(), all.String(), said.String())
	}
}

// A process that has ended by itself was not killed by the demo.
func TestCrash(t *testing.T) {
	p := &proc{name: "the program", path: "/bin/sh", args: []string{"-c", "exit 0"}, log: filepath.Join(t.TempDir(), "log")}
	if err := p.start(); err != nil {
		t.Fatal(err)
	}
	<-p.ended
	if err := p.crash(); err == nil {
		t.Error("the end of a process counts as a kill")
	}
	p.args = []string{"-c", "sleep 20"}
	if err := p.start(); err != nil {
		t.Fatal(err)
	}
	if err := p.crash(); err != nil || p.running() {
		t.Errorf("the kill of a process that runs: %v", err)
	}
}

// TestKillAwmanStandIn kills the stand-in for awman when it is asked to. The
// stand-in forgets everything, so the demo fails, and says why.
func TestKillAwmanStandIn(t *testing.T) {
	t.Parallel()
	out, code := demoRun(t, "none", "-kill-awman", "yes")
	if code != 1 || !strings.Contains(out, "the stand-in for awman dies (SIGKILL") {
		t.Errorf("the demo ended with %d:\n%s", code, out)
	}
}
