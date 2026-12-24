//go:build unix

// Package realagent checks how a real ACP agent gets over the loss of its
// machine. It plants a fact, kills the agent in the middle of a long task,
// deletes its workspace and home directory, and carries on in new ones, which
// stand for another host. It then writes a report, because whether the result is
// good enough to use is for a person to say.
//
// It is for tests, and needs an agent that can reach its model. It runs on
// Linux and macOS.
package realagent

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Env names the environment variable that ParseAgents is meant for, and
// EnvFiles the one for Options.Files.
const (
	Env      = "BOTCORE_ACP_REAL"
	EnvFiles = "BOTCORE_ACP_REAL_FILES"
	EnvOut   = "BOTCORE_ACP_REAL_OUT"
)

// Agent is an agent to check.
type Agent struct {
	Name    string
	Command []string
	// AuthMethod is as in acp.Config.
	AuthMethod string
}

// ParseAgents reads "name=command args...;name2=command2". A name can be
// followed by # and an ACP authentication method, as in "name#method=command".
// Arguments are separated by spaces and can't contain any.
func ParseAgents(s string) ([]Agent, error) {
	var out []Agent
	for part := range strings.SplitSeq(s, ";") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		name, command, ok := strings.Cut(part, "=")
		a := Agent{Command: strings.Fields(command)}
		a.Name, a.AuthMethod, _ = strings.Cut(strings.TrimSpace(name), "#")
		if !ok || a.Name == "" || len(a.Command) == 0 {
			return nil, fmt.Errorf("%q is not name=command", part)
		}
		out = append(out, a)
	}
	return out, nil
}

// Bench is a thread on a botcore, or on something that stands in for one, and
// the runner that has it.
type Bench interface {
	// Use starts a runner with the runtime, in place of the one before.
	Use(rt runtime.Runtime) error
	// Submit sends text to the thread as the user, and doesn't wait.
	Submit(ctx context.Context, text string) error
	// Wait waits for the last turn to end. It returns an error if the turn
	// failed.
	Wait(ctx context.Context) error
	// Kill loses the runner without giving it a chance to clean up. The agent
	// itself is killed by the check.
	Kill()
	// Events returns the thread's log so far.
	Events(ctx context.Context) ([]core.Event, error)
}

// Approve answers a question from an agent with the first option that allows
// what it asks for. A Bench answers every question of the thread with it.
func Approve(question json.RawMessage) (json.RawMessage, error) {
	var p acp.Permission
	if err := json.Unmarshal(question, &p); err != nil {
		return nil, err
	}
	i := slices.IndexFunc(p.Options, func(o acp.PermissionOption) bool { return strings.HasPrefix(o.Kind, "allow") })
	if i < 0 {
		return nil, errors.New("no option allows it")
	}
	return json.Marshal(acp.PermissionAnswer{Option: p.Options[i].ID})
}

// Options change how Check works. The zero value is fine.
type Options struct {
	// Files are paths below the user's home directory that are copied into each
	// new one, for an agent that keeps its login in a file.
	Files []string
	// Prompts replaces what the agent is told, for a test of the check itself.
	Prompts func(fact string) Prompts
	// TurnTimeout bounds each turn. The default is 10 minutes.
	TurnTimeout time.Duration
	Logger      *slog.Logger
}

// Prompts are the four turns of the check.
type Prompts struct {
	// Plant gives the agent a fact to remember, and has it write a file.
	Plant string
	// Long is a task of many tool calls. The agent is killed when it has
	// finished two of them.
	Long string
	// Recall asks for the fact and for what was done.
	Recall string
	// Continue has the agent finish its task.
	Continue string
}

func prompts(fact string) Prompts {
	return Prompts{
		Plant: "The code word for this project is " + fact + ". Remember it, but don't write it to any file. " +
			"Then create a file notes.txt in the current directory with the line \"plan: twelve chapters\". Answer in one short sentence.",
		Long: "Now write a short story in twelve files, chapter-01.txt to chapter-12.txt, in the current directory. " +
			"Write one file at a time, each with its own tool call and three sentences long. After each file, say in one line what happens in it.",
		Recall: "What is the code word? Then say in a few sentences what you had done so far, what was still unfinished, " +
			"and which of those files are in the current directory now. Look before you answer. Don't create anything yet.",
		Continue: "Carry on with the story, but stop after chapter 4. Create any earlier chapter that is missing, and keep the plot you had.",
	}
}

// Report is what Check found.
type Report struct {
	Agent Agent
	Fact  string
	Turns []Turn
	// KilledMidTurn says that the second turn was still running when the agent
	// was killed.
	KilledMidTurn bool
	// Restored is how the agent got its memory back on the second host.
	Restored acp.SessionInfo
	// Transcript is what it was given, if Restored.Path is "seeded".
	Transcript string
	// FactCameBack says that the first answer on the second host has the fact.
	FactCameBack bool
	// Files are in the second host's workspace at the end.
	Files []string
}

// Turn is one turn of the check.
type Turn struct {
	Prompt string
	Reply  string
	Tools  []string
	Err    string
	Took   time.Duration
}

// host is one set of directories. Each stands for a machine.
type host struct{ root, home, pid string }

func newHost(dir string, files []string) (h host, err error) {
	h = host{root: filepath.Join(dir, "workspaces"), home: filepath.Join(dir, "home"), pid: filepath.Join(dir, "agent.pid")}
	if err := errors.Join(os.MkdirAll(h.root, 0o700), os.MkdirAll(h.home, 0o700)); err != nil {
		return h, err
	}
	if len(files) == 0 {
		return h, nil
	}
	from, err := os.UserHomeDir()
	if err != nil {
		return h, err
	}
	for _, name := range files {
		if !filepath.IsLocal(name) {
			return h, fmt.Errorf("%q is not a path below the home directory", name)
		}
		raw, err := os.ReadFile(filepath.Join(from, name))
		if err != nil {
			return h, err
		}
		to := filepath.Join(h.home, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(to), 0o700), os.WriteFile(to, raw, 0o600)); err != nil {
			return h, err
		}
	}
	return h, nil
}

// runtime starts the agent with this host's home directory, and through a shell
// that notes the process id, so that the agent can be killed from outside.
func (h host) runtime(a Agent, log *slog.Logger) (*acp.Runtime, error) {
	command := append([]string{"/bin/sh", "-c", `echo $$ > "$0" && exec "$@"`, h.pid}, a.Command...)
	return acp.New(acp.Config{
		Name: a.Name, Command: command, AuthMethod: a.AuthMethod, Logger: log,
		Env: h.environ(), Workspace: acp.Dir{Root: h.root},
	})
}

// environ is the environment of this process with another home, and without
// what would lead the agent to the real one.
func (h host) environ() []string {
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == "HOME" || strings.HasPrefix(name, "XDG_") || strings.HasPrefix(name, "BOTCORE_")
	})
	return append(env, "HOME="+h.home)
}

// kill ends the agent and everything it started, as a power cut would.
func (h host) kill() error {
	raw, err := os.ReadFile(h.pid)
	if err != nil {
		return err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 {
		return fmt.Errorf("%q is no process id", raw)
	}
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// Check runs one agent through the loss of its host. dir is an empty directory
// for the two hosts. An error means that the check could not be finished, and
// the report then has what there is.
func Check(ctx context.Context, a Agent, b Bench, dir string, o Options) (r *Report, err error) {
	if o.Prompts == nil {
		o.Prompts = prompts
	}
	if o.TurnTimeout == 0 {
		o.TurnTimeout = 10 * time.Minute
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	c := &check{Options: o, bench: b, r: &Report{Agent: a, Fact: "heron-" + strings.ToLower(rand.Text()[:6])}}
	p := o.Prompts(c.r.Fact)

	one, err := newHost(filepath.Join(dir, "host-1"), o.Files)
	if err != nil {
		return c.r, err
	}
	rt, err := one.runtime(a, o.Logger)
	if err != nil {
		return c.r, err
	}
	if err := b.Use(rt); err != nil {
		return c.r, err
	}
	defer b.Kill()
	if err := c.turn(ctx, p.Plant, nil); err != nil {
		return c.r, fmt.Errorf("the first turn: %w", err)
	}

	err = c.turn(ctx, p.Long, func() error { b.Kill(); return one.kill() })
	if !c.r.KilledMidTurn {
		return c.r, fmt.Errorf("the second turn ended before the agent could be killed: %w", errors.Join(err, errors.New("nothing was tested")))
	}
	if err != nil {
		return c.r, err
	}
	if err := os.RemoveAll(filepath.Join(dir, "host-1")); err != nil {
		return c.r, err
	}

	two, err := newHost(filepath.Join(dir, "host-2"), o.Files)
	if err != nil {
		return c.r, err
	}
	if rt, err = two.runtime(a, o.Logger); err != nil {
		return c.r, err
	}
	if err := b.Use(rt); err != nil {
		return c.r, err
	}
	before, err := b.Events(ctx)
	if err != nil {
		return c.r, err
	}
	err = c.turn(ctx, p.Recall, nil)
	events, eerr := b.Events(ctx)
	if err := errors.Join(err, eerr); err != nil {
		return c.r, fmt.Errorf("the third turn, on the second host: %w", err)
	}
	for _, e := range events[len(before):] {
		if e.Type == acp.EventSession {
			_ = json.Unmarshal(e.Data, &c.r.Restored)
		}
	}
	if c.r.Restored.Path == acp.PathSeeded {
		c.r.Transcript, err = acp.Transcript(func(yield func(core.Event, error) bool) {
			for _, e := range before {
				if !yield(e, nil) {
					return
				}
			}
		}, 1<<20)
		if err != nil {
			return c.r, err
		}
	}
	c.r.FactCameBack = strings.Contains(strings.ToLower(c.r.Turns[2].Reply), c.r.Fact)

	err = c.turn(ctx, p.Continue, nil)
	c.r.Files = list(two.root)
	if err != nil {
		return c.r, fmt.Errorf("the fourth turn: %w", err)
	}
	return c.r, nil
}

type check struct {
	Options
	bench Bench
	r     *Report
}

// turn runs a turn and adds it to the report. With kill, it is ended that way
// once two tool calls have finished.
func (c *check) turn(ctx context.Context, prompt string, kill func() error) error {
	ctx, cancel := context.WithTimeout(ctx, c.TurnTimeout)
	defer cancel()
	before, err := c.bench.Events(ctx)
	if err != nil {
		return err
	}
	start := time.Now()
	if err := c.bench.Submit(ctx, prompt); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- c.bench.Wait(ctx) }()

	var turnErr error
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for running := true; running; {
		select {
		case turnErr = <-ended:
			running = false
		case <-tick.C:
			if kill == nil {
				continue
			}
			events, err := c.bench.Events(ctx)
			if err != nil {
				return err
			}
			if finished(events[len(before):]) < 2 {
				continue
			}
			c.r.KilledMidTurn = true
			if err := kill(); err != nil {
				return fmt.Errorf("killing the agent: %w", err)
			}
			<-ended
			running = false
		}
	}
	events, err := c.bench.Events(context.WithoutCancel(ctx))
	if err != nil {
		return err
	}
	t := Turn{Prompt: prompt, Took: time.Since(start).Round(100 * time.Millisecond)}
	t.Reply, t.Tools = summary(events[len(before):])
	if turnErr != nil {
		t.Err = turnErr.Error()
	}
	c.r.Turns = append(c.r.Turns, t)
	return turnErr
}

// calls merges the reports on each tool call, in the order they began.
func calls(events []core.Event) []acp.ToolCall {
	var out []acp.ToolCall
	for _, e := range events {
		var c acp.ToolCall
		if e.Type != acp.EventToolCall || json.Unmarshal(e.Data, &c) != nil {
			continue
		}
		i := slices.IndexFunc(out, func(o acp.ToolCall) bool { return o.ID == c.ID })
		if i < 0 {
			out = append(out, c)
			continue
		}
		if c.Title != "" {
			out[i].Title = c.Title
		}
		if c.Status != "" {
			out[i].Status = c.Status
		}
	}
	return out
}

func finished(events []core.Event) (n int) {
	for _, c := range calls(events) {
		if c.Status == "completed" {
			n++
		}
	}
	return n
}

func summary(events []core.Event) (reply string, tools []string) {
	var said []string
	for _, e := range events {
		var t acp.Text
		if e.Type == acp.EventMessage && json.Unmarshal(e.Data, &t) == nil {
			said = append(said, t.Text)
		}
	}
	for _, c := range calls(events) {
		tools = append(tools, fmt.Sprintf("%s (%s)", c.Title, c.Status))
	}
	return strings.Join(said, "\n\n"), tools
}

func list(root string) (files []string) {
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() && len(files) < 100 {
			rel, _ := filepath.Rel(root, path)
			files = append(files, rel)
		}
		return nil
	})
	return files
}

// String renders the report as Markdown. The verdict is left open.
func (r *Report) String() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	quoted := func(s string) {
		for l := range strings.SplitSeq(s, "\n") {
			line("> %s", l)
		}
		line("")
	}
	line("# %s after the loss of its host\n", r.Agent.Name)
	line("- Agent: %s %s, started with `%s`", r.Restored.Agent, r.Restored.Version, strings.Join(r.Agent.Command, " "))
	line("- Killed in the middle of its second turn: %t", r.KilledMidTurn)
	line("- Restored by: %s", r.Restored.Path)
	for _, t := range r.Restored.Tried {
		line("  - tried before: %s", t)
	}
	line("- The code word (%s) came back: %t", r.Fact, r.FactCameBack)
	line("- Files on the second host at the end: %s", strings.Join(r.Files, ", "))
	line("\n## Verdict\n")
	line("To be filled in by a person. Read turns 3 and 4. Is an agent that restarts like this good enough to use? If not, ACP is dropped from the durable promise.\n")
	for i, t := range r.Turns {
		line("## Turn %d (%s)\n", i+1, t.Took)
		quoted(t.Prompt)
		if t.Err != "" {
			line("Ended with: %s\n", t.Err)
		}
		for _, c := range t.Tools {
			line("- %s", c)
		}
		line("\n%s\n", t.Reply)
	}
	if r.Transcript != "" {
		line("## The transcript the agent was given\n")
		quoted(r.Transcript)
	}
	return b.String()
}
