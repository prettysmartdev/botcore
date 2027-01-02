//go:build unix

package cli

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

// said is what the runners and the log wrote, for many goroutines.
type said struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *said) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *said) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// makeProject writes a project whose runner is the script, with the recipe of
// a set-up before it.
func makeProject(t *testing.T, name, setup, script string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"Makefile":  ".PHONY: " + RunTarget + " setup\n" + RunTarget + ": setup\n\texec sh runner.sh\nsetup:\n\t" + setup + "\n",
		"runner.sh": "echo $$ > pid\n" + script + "\n",
	}
	for file, text := range files {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// started starts the runners of the directories, as "botcore dev" does once it
// serves.
func started(t *testing.T, dirs ...string) (*runners, *said) {
	t.Helper()
	ps, err := projects(dirs)
	if err != nil {
		t.Fatal(err)
	}
	out := &said{}
	log := slog.New(&devLog{out: out})
	environ := append(os.Environ(), "BOTCORE_INSTALLATION_KEY=not-for-runners", "BOTCORE_DATABASE_URL=not-for-runners")
	d := command.DevInfo{Env: []string{"BOTCORE_URL=http://botcore.invalid", "BOTCORE_TOKEN=the-token"}}
	rs := startRunners(ps, "", environ, d, log, func(p project, line string) { _, _ = out.Write([]byte(p.name + " | " + line + "\n")) })
	t.Cleanup(func() {
		for _, r := range rs.all {
			killGroup(r.cmd)
		}
	})
	return rs, out
}

// gone reports whether the process that the runner's script was is gone.
func gone(t *testing.T, dir string) bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "pid"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if syscall.Kill(pid, 0) != nil {
		return true
	}
	time.Sleep(200 * time.Millisecond) // whoever has it now may take a moment to see that it has ended
	return syscall.Kill(pid, 0) != nil
}

func waitFor(t *testing.T, out *said, text string) {
	t.Helper()
	await.Until(t, "the line "+text, func() bool { return strings.Contains(out.String(), text) })
	if t.Failed() {
		t.Logf("what was said:\n%s", out.String())
	}
}

// A runner is set up and started with where botcore is and nothing else of
// botcore's, and a stop ends it and what it started.
func TestRunnerStartsAndStops(t *testing.T) {
	dir := makeProject(t, "one", "@echo set up", `sleep 300 &
trap 'echo stopping in order; kill $!; exit 0' INT
echo "at $BOTCORE_URL with $BOTCORE_TOKEN key=${BOTCORE_INSTALLATION_KEY:-none} db=${BOTCORE_DATABASE_URL:-none}"
wait`)
	rs, out := started(t, dir)
	waitFor(t, out, "one | at http://botcore.invalid with the-token key=none db=none")
	if !strings.Contains(out.String(), "one | set up\n") {
		t.Errorf("the set-up said nothing:\n%s", out)
	}
	rs.stop()
	if !strings.Contains(out.String(), "one | stopping in order") {
		t.Errorf("the runner was not told to stop as Ctrl-C does:\n%s", out)
	}
	if !gone(t, dir) {
		t.Error("the runner is still there after the stop")
	}
	if strings.Contains(out.String(), "has ended") || strings.Contains(out.String(), "***") {
		t.Errorf("a stop that was asked for looks like a failure:\n%s", out)
	}
	rs.stop() // a second one does nothing
}

// A runner that doesn't listen is killed, with what it started, and that is said.
func TestRunnerIgnoresTheStop(t *testing.T) {
	old := runGrace
	runGrace = 300 * time.Millisecond
	defer func() { runGrace = old }()
	dir := makeProject(t, "deaf", "@true", `trap '' INT
sh -c 'trap "" INT; echo $$ > child; echo ready; while :; do sleep 1; done'`)
	rs, out := started(t, dir)
	waitFor(t, out, "deaf | ready")
	began := time.Now()
	rs.stop()
	if took := time.Since(began); took < runGrace || took > 10*time.Second {
		t.Errorf("the stop took %v", took)
	}
	if !strings.Contains(out.String(), "didn't stop in time and was killed  runner=deaf") {
		t.Errorf("nothing says that it was killed:\n%s", out)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "child"))
	pid, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
	if pid == 0 {
		t.Fatalf("the runner started nothing: %q", raw)
	}
	// Whoever has it now may take a moment to see that it has ended.
	await.Until(t, "the process that the runner started to be gone", func() bool { return syscall.Kill(pid, 0) != nil })
}

// Of several runners, one that ends, one whose set-up fails and one without the
// target are said, each in its own way, and the one that works goes on.
func TestRunnersFailAlone(t *testing.T) {
	works := makeProject(t, "works", "@true", `echo here; trap 'exit 0' INT; while :; do sleep 1; done`)
	ends := makeProject(t, "ends", "@true", `echo bye; exit 3`)
	setup := makeProject(t, "setup", "@echo no network; exit 1", `echo never`)
	bare := makeProject(t, "bare", "@true", "")
	if err := os.WriteFile(filepath.Join(bare, "Makefile"), []byte("other:\n\t@true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rs, out := started(t, works, ends, setup, bare)
	for _, want := range []string{
		"works | here",
		"ends | bye",
		"error: the runner has ended, and botcore goes on without it  runner=ends  exit=2",
		"setup | no network",
		"error: the runner has ended, and botcore goes on without it  runner=setup  exit=2",
		"error: the runner's Makefile has no target botcore/run  runner=bare",
	} {
		waitFor(t, out, want)
	}
	if strings.Contains(out.String(), "never") {
		t.Errorf("the runner started after a set-up that failed:\n%s", out)
	}
	if gone(t, works) {
		t.Errorf("the runner that works ended with the others:\n%s", out)
	}
	rs.stop()
	if !gone(t, works) {
		t.Error("the runner is still there after the stop")
	}
}

// What a runner prints can't give orders to the terminal.
func TestRunnerOutputIsCleaned(t *testing.T) {
	dir := makeProject(t, "loud", "@true", `printf '\033[31mred\033[0m and \033]0;title\007plain\r\n'; printf 'a\033[2Jb\n'; trap 'exit 0' INT; while :; do sleep 1; done`)
	rs, out := started(t, dir)
	waitFor(t, out, "loud | ab\n")
	rs.stop()
	if !strings.Contains(out.String(), "loud | red and plain\n") || strings.ContainsAny(out.String(), "\x1b\x07\r") {
		t.Errorf("the output is %q", out.String())
	}
}

func TestProjects(t *testing.T) {
	a := makeProject(t, "app", "@true", "")
	b := makeProject(t, "app", "@true", "")
	c := makeProject(t, "other", "@true", "")
	empty := t.TempDir()
	ps, err := projects([]string{a, b, c})
	if err != nil {
		t.Fatal(err)
	}
	if ps[0].name == ps[1].name || !strings.HasSuffix(ps[0].name, "/app") || !strings.HasSuffix(ps[1].name, "/app") || ps[2].name != "other" {
		t.Errorf("the names are %q, %q and %q", ps[0].name, ps[1].name, ps[2].name)
	}
	for _, tc := range []struct {
		dirs []string
		want string
	}{
		{[]string{filepath.Join(empty, "missing")}, "that is no directory"},
		{[]string{filepath.Join(a, "Makefile")}, "that is no directory"},
		{[]string{empty}, "there is no Makefile"},
		{[]string{a, filepath.Join(a, ".")}, "is there twice"},
	} {
		if _, err := projects(tc.dirs); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("projects(%q) is %v, want %q", tc.dirs, err, tc.want)
		}
	}
	t.Setenv("PATH", empty)
	if _, err := projects([]string{a}); err == nil || !strings.Contains(err.Error(), "needs make") {
		t.Errorf("without make: %v", err)
	}
}

// The name of a component has its colour only in a terminal that shows colours, and
// is there without it everywhere.
func TestLabels(t *testing.T) {
	var terminal, view bytes.Buffer
	out := &redirect{to: &terminal, home: &terminal}
	l := newLabels(out, true, "botcore", "app")
	_, _ = l.of("botcore", 0).Write([]byte("one\n          Fix: two\n"))
	_, _ = l.of("app", 1).Write([]byte("three\n"))
	if want := "\x1b[36mbotcore | \x1b[0mone\n\x1b[36mbotcore | \x1b[0m          Fix: two\n\x1b[32mapp     | \x1b[0mthree\n"; terminal.String() != want {
		t.Errorf("in a terminal: %q, want %q", terminal.String(), want)
	}
	out.set(&view) // the view has its own colours
	_, _ = l.of("app", 1).Write([]byte("four\n"))
	if want := "app     | four\n"; view.String() != want {
		t.Errorf("in the view: %q, want %q", view.String(), want)
	}
	terminal.Reset()
	out.set(&terminal)
	_, _ = newLabels(out, false, "botcore", "app").of("app", 1).Write([]byte("five\n"))
	if want := "app     | five\n"; terminal.String() != want {
		t.Errorf("without colours: %q, want %q", terminal.String(), want)
	}
}

// instance is a botcore that only waits, and says when it was told to stop.
type instance struct{ stopped chan time.Time }

func (instance) Addr() string { return "127.0.0.1:1" }
func (i instance) Run(ctx context.Context) error {
	<-ctx.Done()
	i.stopped <- time.Now()
	return nil
}

// The runners stop before botcore does, so that they can give their threads back.
func TestRunnersStopBeforeBotcore(t *testing.T) {
	dir := makeProject(t, "one", "@true", `trap 'sleep 0.3; echo done > stopped; exit 0' INT
echo ready
while :; do sleep 0.1; done`)
	i := instance{make(chan time.Time, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	done, outs := make(chan error, 1), make(chan *said, 1)
	go func() {
		done <- withRunners{i, func() *runners {
			rs, out := started(t, dir)
			outs <- out
			return rs
		}}.Run(ctx)
	}()
	out := await.Get(t, "the runners to start", outs)
	waitFor(t, out, "ready")
	cancel()
	if err := await.Get(t, "botcore to stop", done); err != nil {
		t.Fatal(err)
	}
	stopped, err := os.Stat(filepath.Join(dir, "stopped"))
	if err != nil {
		t.Fatalf("the runner didn't stop in order: %v\n%s", err, out)
	}
	// The time of a file can be a little behind the clock.
	if runner, botcore := stopped.ModTime(), <-i.stopped; botcore.Before(runner.Add(-50 * time.Millisecond)) {
		t.Errorf("botcore was told to stop at %v, before the runner had stopped at %v", botcore, runner)
	}
}

// A program that left the runner's group and keeps its output open holds nothing
// up: neither the news that the runner has ended, nor the stop.
func TestRunnerLeavesAProgramBehind(t *testing.T) {
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("there is no setsid to leave the group with")
	}
	dir := makeProject(t, "one", "@true", `setsid sleep 30 &
echo $! > left
echo bye
exit 4`)
	rs, out := started(t, dir)
	waitFor(t, out, "the runner has ended, and botcore goes on without it  runner=one  exit=2")
	began := time.Now()
	rs.stop()
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the stop took %v", took)
	}
	if strings.Contains(out.String(), "was killed") {
		t.Errorf("a runner that had ended was stopped once more:\n%s", out)
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "left")); err == nil {
		if pid, _ := strconv.Atoi(strings.TrimSpace(string(raw))); pid > 1 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

// A directory with botcore's own name gets another one, so that its lines can't
// pass for botcore's.
func TestProjectNamedBotcore(t *testing.T) {
	ps, err := projects([]string{makeProject(t, "botcore", "@true", "")})
	if err != nil {
		t.Fatal(err)
	}
	if ps[0].name == "botcore" || !strings.HasSuffix(ps[0].name, "/botcore") {
		t.Errorf("its name is %q", ps[0].name)
	}
}

// A second Ctrl-C doesn't wait for a runner that takes long to stop.
func TestSecondCtrlCKillsTheRunners(t *testing.T) {
	// What a test of this program gets by mistake doesn't end it.
	keep := make(chan os.Signal, 2)
	signal.Notify(keep, os.Interrupt)
	defer signal.Stop(keep)
	dir := makeProject(t, "deaf", "@true", `trap '' INT
echo ready
while :; do sleep 0.1; done`)
	rs, out := started(t, dir)
	waitFor(t, out, "deaf | ready")
	began, done := time.Now(), make(chan struct{})
	go func() {
		defer close(done)
		rs.stop()
	}()
	waitFor(t, out, "the runners stop")
	await.Until(t, "the second Ctrl-C to be heard", func() bool {
		_ = syscall.Kill(os.Getpid(), syscall.SIGINT)
		select {
		case <-done:
			return true
		case <-time.After(50 * time.Millisecond):
			return false
		}
	})
	if took := time.Since(began); took > runGrace/2 {
		t.Errorf("the stop took %v", took)
	}
	if !strings.Contains(out.String(), "the runner was killed before it had stopped  runner=deaf") || !gone(t, dir) {
		t.Errorf("the runner was not killed:\n%s", out)
	}
}

// A group that stays after it was killed, as where nobody reaps what has ended, doesn't
// hold botcore up for good.
func TestStopEndsWithoutTheGroup(t *testing.T) {
	old := runGrace
	runGrace = 100 * time.Millisecond
	defer func() { runGrace = old }()
	cmd := exec.Command("true")
	ownGroup(cmd)
	if err := cmd.Run(); err != nil { // its group is gone, so that no signal reaches anything
		t.Fatal(err)
	}
	out := &said{}
	r := &runner{project: project{name: "one"}, cmd: cmd, ended: make(chan struct{})} // never closed
	rs := &runners{log: slog.New(&devLog{out: out}), all: []*runner{r}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		rs.stop()
	}()
	await.Get(t, "the stop to end", done)
}
