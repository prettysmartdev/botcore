//go:build unix

package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/cli"
)

// project writes a project whose Makefile sets it up and starts a runner, which
// is a script that says where botcore is and waits for its stop.
func project(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for file, text := range map[string]string{
		"Makefile": ".PHONY: botcore/run\nbotcore/run: set-up\n\texec sh runner.sh\nset-up:\n\t@echo set up > $@; echo setting up\n",
		"runner.sh": `trap 'echo stopped in order; exit 0' INT
echo $$ > pid
printf 'runner at %s with \033[31m%s\033[0m\n' "$BOTCORE_URL" "$BOTCORE_TOKEN"
while :; do sleep 0.1; done
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// devRun starts "botcore dev --run" for a new project and waits for its runner.
func devRun(t *testing.T, env map[string]string, change func(*cli.Env), args ...string) (p *program, dir string) {
	t.Helper()
	dir = project(t, "app")
	env = mergeEnv(env, map[string]string{"PATH": os.Getenv("PATH")})
	p = start(t, env, change, append([]string{"dev", "--dir", filepath.Join(t.TempDir(), "dev"), "--run", dir}, args...)...)
	p.until(t, "the runner to start", func() bool { return strings.Contains(p.log.String(), "runner at http://127.0.0.1:") })
	return p, dir
}

func mergeEnv(a, b map[string]string) map[string]string {
	all := map[string]string{}
	for _, m := range []map[string]string{b, a} {
		for k, v := range m {
			all[k] = v
		}
	}
	return all
}

// runnerGone waits until the runner's process is gone.
func runnerGone(t *testing.T, dir string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "pid"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	await.Until(t, "the runner to be gone", func() bool { return syscall.Kill(pid, 0) != nil })
}

// "botcore dev --run DIR" sets the project up, starts its runner with where
// botcore is, names whose line each line is, and stops the runner before itself.
func TestDevRun(t *testing.T) {
	p, dir := devRun(t, nil, nil)
	p.serves(t)
	p.end(t)
	log := p.log.String()
	for _, want := range []string{
		"botcore | ", "  botcore is serving", "app     | setting up\n",
		"app     | runner at http://127.0.0.1:", " with botcore-dev-token-not-a-secret\n", "app     | stopped in order\n",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("the log has no %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, "\x1b") || strings.Contains(log, "***") || strings.Contains(log, "has ended") {
		t.Errorf("the log has colours in a pipe, or calls the stop a failure:\n%q", log)
	}
	if runner, botcore := strings.Index(log, "stopped in order"), strings.Index(log, "botcore has stopped"); runner > botcore {
		t.Errorf("botcore stopped before its runner:\n%s", log)
	}
	runnerGone(t, dir)

	// The second start doesn't set up again: make sees that it is done.
	p = start(t, map[string]string{"PATH": os.Getenv("PATH")}, nil, "dev", "--dir", filepath.Join(t.TempDir(), "dev"), "--run", dir)
	p.until(t, "the runner to start again", func() bool { return strings.Contains(p.log.String(), "runner at") })
	p.end(t)
	if strings.Contains(p.log.String(), "setting up") {
		t.Errorf("it was set up twice:\n%s", p.log.String())
	}
}

// The names have colours in a terminal, unless it or the user wants none.
func TestDevRunColours(t *testing.T) {
	for name, tc := range map[string]struct {
		env      map[string]string
		terminal bool
		colours  bool
	}{
		"terminal": {nil, true, true},
		"pipe":     {nil, false, false},
		"NO_COLOR": {map[string]string{"NO_COLOR": "1"}, true, false},
		"dumb":     {map[string]string{"TERM": "dumb"}, true, false},
	} {
		p, _ := devRun(t, tc.env, func(e *cli.Env) { e.LogTerminal = tc.terminal })
		p.end(t)
		log := p.log.String()
		if got := strings.Contains(log, "\x1b[36mbotcore | \x1b[0m") && strings.Contains(log, "\x1b[32mapp     | \x1b[0mrunner at"); got != tc.colours {
			t.Errorf("%s: colours %v, want %v:\n%q", name, got, tc.colours, log)
		}
		// The runner's own colours never get through.
		if strings.Contains(log, "\x1b[31m") || !strings.Contains(log, "with botcore-dev-token-not-a-secret") {
			t.Errorf("%s: the runner's line is wrong:\n%q", name, log)
		}
	}
}

// With --json, the lines of the runner are objects as those of botcore are.
func TestDevRunJSON(t *testing.T) {
	p, _ := devRun(t, nil, nil, "--json")
	p.end(t)
	found := false
	for line := range strings.Lines(p.log.String()) {
		var entry struct{ Msg, Runner string }
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Errorf("a line of the log is no JSON: %q", line)
		}
		found = found || entry.Runner == "app" && strings.HasPrefix(entry.Msg, "runner at http://")
	}
	if !found {
		t.Errorf("the runner's line is not in the log:\n%s", p.log.String())
	}
}

// The view gets the names, to give them colours of its own, and lines without any.
func TestDevRunView(t *testing.T) {
	var log buffer
	var components []string
	dir := project(t, "app")
	p := start(t, map[string]string{"PATH": os.Getenv("PATH")}, func(e *cli.Env) {
		e.Terminal, e.LogTerminal = true, true
		e.View = func(ctx context.Context, v cli.View) error {
			components = v.Components
			v.Logs(&log)
			await.Until(t, "the runner's line in the view", func() bool { return strings.Contains(log.String(), "runner at") })
			return nil // the user closes it
		}
	}, "dev", "--dir", filepath.Join(t.TempDir(), "dev"), "--run", dir)
	if exit := p.wait(t); exit != 0 {
		t.Errorf("exit %d", exit)
	}
	if !slices.Equal(components, []string{"botcore", "app"}) {
		t.Errorf("the view got the names %q", components)
	}
	if got := log.String(); !strings.Contains(got, "app     | runner at") || strings.Contains(got, "\x1b") {
		t.Errorf("the view got %q", got)
	}
	runnerGone(t, dir)
}

func TestDevRunRefusals(t *testing.T) {
	empty := t.TempDir()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--run", filepath.Join(empty, "missing")}, "that is no directory"},
		{[]string{"--run", empty}, "there is no Makefile"},
		{[]string{"--run", ""}, "--run"},
		{[]string{"--run"}, "--run"},
	} {
		exit, _, log := run(t, map[string]string{"PATH": os.Getenv("PATH")}, append([]string{"dev", "--dir", filepath.Join(t.TempDir(), "dev")}, tc.args...)...)
		if exit != 2 || !strings.Contains(log, tc.want) || strings.Contains(log, "serving") {
			t.Errorf("%q: exit %d, %q", tc.args, exit, log)
		}
	}
}

// If botcore is killed, its runner doesn't stay behind: the guard stops it.
func TestDevRunKilled(t *testing.T) {
	dir := project(t, "app")
	cmd := exec.Command(os.Args[0], "dev", "--no-tui", "--dir", filepath.Join(t.TempDir(), "dev"), "--run", dir)
	cmd.Env = append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1")
	log := &heard{}
	cmd.Stdout, cmd.Stderr = io.Discard, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if t.Failed() {
			t.Logf("the log:\n%s", log)
		}
	}()
	log.wait(t, "runner at http://127.0.0.1:")
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	runnerGone(t, dir)
}
