package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// RunTarget is the target of a project's Makefile that "botcore dev --run" makes.
// It sets the project up, as far as that is needed, and ends as its runner.
const RunTarget = "botcore/run"

// guardCommand is how botcore starts itself as the guard of a runner. It is no
// command for people, so the help doesn't have it.
const guardCommand = "__guard-runner"

// runGrace is how long the runners have to stop, from the signal that Ctrl-C would
// send them to the one that nobody can ignore. A runner gives its threads back in
// that time, so that their turns go on at once after the next start.
var runGrace = 20 * time.Second

// killGrace is how long botcore waits for the system to clear away what it killed.
// In a container whose first process reaps nobody, that never happens: what is left
// then runs no more, but its group is there for good.
const killGrace = 2 * time.Second

// project is a directory that "--run" names.
type project struct {
	// name is what its lines in the log begin with.
	name, dir string
}

// projects checks the directories of "--run" before anything starts, and names
// them: each by its last part, and those that would share a name by as much more
// of the path as tells them apart.
func projects(dirs []string) ([]project, error) {
	if len(dirs) == 0 {
		return nil, nil
	}
	if !canRun {
		return nil, errors.New("--run needs a system with make and process groups, such as Linux or macOS")
	}
	var ps []project
	for _, dir := range dirs {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return nil, fmt.Errorf("--run %s: %w", dir, err)
		}
		if info, err := os.Stat(abs); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("--run %s: that is no directory", dir)
		}
		if real, err := filepath.EvalSymlinks(abs); err == nil {
			abs = real
		}
		if slices.ContainsFunc(ps, func(p project) bool { return p.dir == abs }) {
			return nil, fmt.Errorf("--run %s is there twice. One directory has one runner; for a second one, give its Makefile in another directory the same commands", dir)
		}
		if !slices.ContainsFunc([]string{"GNUmakefile", "makefile", "Makefile"}, func(name string) bool {
			info, err := os.Stat(filepath.Join(abs, name))
			return err == nil && !info.IsDir()
		}) {
			return nil, fmt.Errorf("--run %s: there is no Makefile. --run makes the target %s of the project's Makefile, which starts its runner. \"botcore new\" writes one with a starter, or add these lines to a new Makefile, with a tab before the command:\n\n%s", dir, RunTarget, targetLines)
		}
		ps = append(ps, project{dir: abs})
	}
	if _, err := exec.LookPath("make"); err != nil {
		return nil, errors.New("--run needs make, and there is none on the PATH. Install it (macOS: xcode-select --install; Debian and Ubuntu: apt install make), or start the runner yourself in another terminal")
	}
	for i := range ps {
		parts := strings.Split(filepath.ToSlash(ps[i].dir), "/")
		for n := 1; n <= len(parts); n++ {
			ps[i].name = strings.Join(parts[len(parts)-n:], "/")
			// "botcore" is the name of botcore's own lines.
			if ps[i].name != "botcore" && !slices.ContainsFunc(ps, func(o project) bool {
				return o.dir != ps[i].dir && strings.HasSuffix("/"+filepath.ToSlash(o.dir), "/"+ps[i].name)
			}) {
				break
			}
		}
		ps[i].name = clean(ps[i].name)
	}
	return ps, nil
}

// targetLines is the least that a Makefile needs for "--run".
const targetLines = "    .PHONY: " + RunTarget + "\n    " + RunTarget + ":\n    \texec <the command that starts your runner>\n"

// runners are the runners of "botcore dev --run", each the make of one project in
// a process group of its own. So a Ctrl-C in the terminal reaches only botcore, which
// stops them first and itself after them, while they can still give their threads back.
type runners struct {
	log     *slog.Logger
	all     []*runner
	stopped sync.Once
}

type runner struct {
	project
	cmd *exec.Cmd
	// exited is closed when make has ended, and ended when nothing of its process
	// group is left either and its output is read. From then on the group's number
	// is nobody's, and may become another program's, so nothing is sent to it.
	exited, ended chan struct{}
	// dismiss tells the runner's guard that there is nothing left to guard.
	dismiss func()
	mu      sync.Mutex
	// stopping says that botcore told it to end, so that its end is no news.
	stopping bool
	// noTarget says that make found no target for "--run".
	noTarget bool
	// output is what the runner and its programs write to, and read is closed when
	// it has been read to its end or closed.
	output *os.File
	read   chan struct{}
}

// startRunners starts the make of each project, with where botcore is in its
// environment and nothing else of botcore's. say gets each line that one prints.
// One that doesn't start is said, and doesn't stop the others.
func startRunners(ps []project, self string, environ []string, d command.DevInfo, log *slog.Logger, say func(p project, line string)) *runners {
	env := slices.DeleteFunc(slices.Clone(environ), func(kv string) bool { return strings.HasPrefix(kv, "BOTCORE_") })
	env = append(env, d.Env...)
	rs := &runners{log: log}
	for _, p := range ps {
		r := &runner{project: p, exited: make(chan struct{}), ended: make(chan struct{}), dismiss: func() {}}
		if err := r.start(env, func(line string) { say(p, line) }); err != nil {
			log.Error("the runner didn't start", "runner", p.name, "error", err.Error())
			continue
		}
		if self != "" {
			r.dismiss = guard(self, r.cmd)
		}
		go r.end()
		log.Info("the runner starts", "runner", p.name, "command", "make "+RunTarget, "in", p.dir)
		rs.all = append(rs.all, r)
		go rs.watch(r)
	}
	return rs
}

func (r *runner) start(env []string, say func(string)) error {
	read, write, err := os.Pipe()
	if err != nil {
		return err
	}
	// The input is empty: a runner in the background has nobody to ask.
	r.cmd = exec.Command("make", RunTarget)
	r.cmd.Dir, r.cmd.Env, r.cmd.Stdout, r.cmd.Stderr = r.dir, env, write, write
	ownGroup(r.cmd)
	err = r.cmd.Start()
	_ = write.Close()
	if err != nil {
		_ = read.Close()
		return err
	}
	go func() {
		_ = r.cmd.Wait()
		close(r.exited)
	}()
	r.read = make(chan struct{})
	go func() {
		defer close(r.read)
		in := bufio.NewReaderSize(read, 64<<10)
		for {
			line, err := in.ReadSlice('\n')
			if len(line) > 0 {
				r.said(strings.TrimRight(string(line), "\r\n"), say)
			}
			if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
				return
			}
		}
	}()
	r.output = read
	return nil
}

// end waits until the runner and everything in its group are gone, and then for
// the rest of the output, but not for long: a program that left the group on
// purpose may keep the output open for as long as it likes.
func (r *runner) end() {
	<-r.exited
	for groupAlive(r.cmd) {
		time.Sleep(20 * time.Millisecond)
	}
	r.dismiss()
	select {
	case <-r.read:
	case <-time.After(500 * time.Millisecond):
	}
	_ = r.output.Close()
	<-r.read
	close(r.ended)
}

var (
	// escapes are the orders to a terminal that programs colour their output with.
	escapes = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?|\x1b[@-_]?`)
	// makeStopped is what make says about a recipe that a signal ended.
	makeStopped = regexp.MustCompile(`^make(\[\d+\])?: \*\*\* `)
	noRule      = regexp.MustCompile("No rule to make target [`']" + regexp.QuoteMeta(RunTarget) + "'")
)

// said passes a line of the runner on, without what would give orders to the
// terminal, and without make's complaint about a stop that botcore asked for.
func (r *runner) said(line string, say func(string)) {
	line = clean(escapes.ReplaceAllString(line, ""))
	r.mu.Lock()
	stopping := r.stopping
	r.noTarget = r.noTarget || noRule.MatchString(line)
	r.mu.Unlock()
	if stopping && makeStopped.MatchString(line) || strings.TrimSpace(line) == "" {
		return
	}
	say(line)
}

// watch says so when a runner ends that nobody told to. botcore goes on, and
// doesn't start it again: what ended it once would end it again.
func (rs *runners) watch(r *runner) {
	<-r.exited
	select { // the lines that say why come first, if they come soon
	case <-r.ended:
	case <-time.After(time.Second):
	}
	r.mu.Lock()
	stopping, noTarget := r.stopping, r.noTarget
	r.mu.Unlock()
	if stopping {
		return
	}
	switch code := r.cmd.ProcessState.ExitCode(); {
	case noTarget:
		rs.log.Error("the runner's Makefile has no target "+RunTarget, "runner", r.name,
			"fix", "add to the Makefile in "+r.dir+" a line \""+RunTarget+":\" and under it, after a tab, \"exec\" and the command that starts the runner. Then start again")
	case code == 0:
		rs.log.Warn("the runner has ended, and botcore goes on without it", "runner", r.name, "fix", "to start it again, stop botcore and start it again")
	default:
		rs.log.Error("the runner has ended, and botcore goes on without it", "runner", r.name, "exit", code,
			"fix", "its lines above say why. To start it again, stop botcore and start it again")
	}
}

// stop ends all runners at the same time and returns when they and what they
// started are gone. They get the signal of Ctrl-C first, and after runGrace the one
// that ends a process at once. A second Ctrl-C or SIGTERM sends that one without waiting.
func (rs *runners) stop() {
	rs.stopped.Do(func() {
		if len(rs.all) == 0 {
			return
		}
		rs.log.Info("the runners stop; Ctrl-C kills them at once", "at_most", runGrace.String())
		again, atOnce := make(chan os.Signal, 1), make(chan struct{})
		signal.Notify(again, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(again)
		over := make(chan struct{})
		defer close(over)
		go func() {
			select {
			case <-again:
				close(atOnce)
			case <-over:
			}
		}()
		var wg sync.WaitGroup
		for _, r := range rs.all {
			wg.Go(func() {
				r.mu.Lock()
				r.stopping = true
				r.mu.Unlock()
				left := time.NewTimer(runGrace)
				defer left.Stop()
				select {
				case <-r.ended: // by itself, earlier
					return
				default:
					interruptGroup(r.cmd)
				}
				select {
				case <-r.ended:
					return
				case <-left.C:
					rs.log.Warn("the runner didn't stop in time and was killed", "runner", r.name, "after", runGrace.String())
				case <-atOnce:
					rs.log.Warn("the runner was killed before it had stopped", "runner", r.name)
				}
				select {
				case <-r.ended:
					return
				default:
					killGroup(r.cmd)
				}
				select {
				case <-r.ended:
				case <-time.After(killGrace):
				}
			})
		}
		wg.Wait()
	})
}

// withRunners is an instance with the runners of "--run" beside it. They start
// when it runs, and when it is told to stop, they stop before it does.
type withRunners struct {
	Instance
	start func() *runners
}

func (w withRunners) Run(ctx context.Context) error {
	serving, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	rs := w.start()
	over := make(chan struct{})
	defer close(over)
	go func() {
		select {
		case <-ctx.Done():
			rs.stop()
			stop()
		case <-over:
		}
	}()
	err := w.Instance.Run(serving)
	rs.stop() // if botcore ended by itself
	return err
}

// labels puts the name of its component in front of each line, so that the lines
// of botcore and of each runner can be told apart, with a colour of its own where
// the log goes to a terminal that shows colours.
type labels struct {
	out   *redirect
	width int
	// colours says that the terminal shows them.
	colours bool
}

// The colours of the components: botcore has the first one, and the runners the
// others in turn. They are the plain colours that every terminal has, so each
// theme shows them in a way that can be read.
var componentColours = []string{"36", "32", "33", "35", "34", "31"}

func newLabels(out *redirect, colours bool, names ...string) *labels {
	l := &labels{out: out, colours: colours}
	for _, n := range names {
		l.width = max(l.width, len([]rune(n)))
	}
	return l
}

// of returns where the component with this place among the names writes.
func (l *labels) of(name string, place int) io.Writer {
	return labelled{l, name, componentColours[place%len(componentColours)]}
}

type labelled struct {
	*labels
	name, colour string
}

// Write takes whole lines.
func (l labelled) Write(p []byte) (int, error) {
	plain := fmt.Sprintf("%-*s | ", l.width, l.name)
	coloured := "\x1b[" + l.colour + "m" + plain + "\x1b[0m"
	var b, c strings.Builder
	for line := range strings.Lines(string(p)) {
		b.WriteString(plain + line)
		c.WriteString(coloured + line)
	}
	if err := l.out.write(b.String(), c.String(), l.colours); err != nil {
		return 0, err
	}
	return len(p), nil
}
