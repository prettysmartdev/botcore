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
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The environment variables a test takes its settings from. EnvSwitch has to be 1
// for any of them to count, because real agents cost model calls, and people
// keep the others in their shell. Only "make test-real" sets it. The rest are
// the agents, as for ParseAgents; files for Options.Files, separated by commas; anything for
// Options.Keep; and the directory for the reports.
const (
	EnvSwitch = "BOTCORE_TEST_REAL"
	Env       = "BOTCORE_TEST_REAL_ACP"
	EnvFiles  = "BOTCORE_TEST_REAL_ACP_FILES"
	EnvKeep   = "BOTCORE_TEST_REAL_ACP_KEEP"
	EnvOut    = "BOTCORE_TEST_REAL_ACP_OUT"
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

// Agents returns the agents that the variable names. It skips the test if there
// are none, or if EnvSwitch isn't 1.
func Agents(t *testing.T, variable string) []Agent {
	t.Helper()
	agents, skip, err := named(os.Getenv, variable)
	if err != nil {
		t.Fatal(err)
	}
	if skip != "" {
		t.Skip(skip)
	}
	return agents
}

func named(getenv func(string) string, variable string) (agents []Agent, skip string, err error) {
	if getenv(EnvSwitch) != "1" {
		return nil, EnvSwitch + " isn't 1; \"make test-real\" runs the tests that use real agents", nil
	}
	if agents, err = ParseAgents(getenv(variable)); len(agents) == 0 {
		skip = variable + " names no agents"
	}
	return agents, skip, err
}

// Test runs Check for the agents named in the environment, with a new Bench for
// each, and writes a report for each. It skips the test as Agents does.
func Test(t *testing.T, bench func(t *testing.T) Bench) {
	agents := Agents(t, Env)
	var err error
	out := os.Getenv(EnvOut)
	if out == "" {
		out, err = os.MkdirTemp("", "botcore-acp-real-")
	} else {
		err = os.MkdirAll(out, 0o700)
	}
	if err != nil {
		t.Fatal(err)
	}
	o := Options{Keep: os.Getenv(EnvKeep) != "", Files: Files()}
	for _, a := range agents {
		t.Run(a.Name, func(t *testing.T) {
			r, err := Check(t.Context(), a, bench(t), t.TempDir(), o)
			report := filepath.Join(out, a.Name+".md")
			if werr := os.WriteFile(report, []byte(r.String()), 0o600); werr != nil {
				t.Error(werr)
			}
			t.Logf("report: %s", report)
			if err != nil {
				t.Fatal(err)
			}
			if !r.FactCameBack {
				t.Error("the agent does not know the code word any more")
			}
		})
	}
}

// Files returns what EnvFiles names.
func Files() []string {
	if v := os.Getenv(EnvFiles); v != "" {
		return strings.Split(v, ",")
	}
	return nil
}

// Bench is a thread on a botcore, or on something that stands in for one, and
// the runner that has it. Check calls its methods one at a time.
type Bench interface {
	// Use starts a runner that offers the runtime of a host, after the one
	// before was killed.
	Use(h Host) error
	// Submit sends text to the thread as the user, and doesn't wait.
	Submit(ctx context.Context, text string) (core.TurnID, error)
	// Answer answers a question of the turn.
	Answer(ctx context.Context, turn core.TurnID, key string, answer json.RawMessage) error
	// Kill loses the runner without giving it a chance to clean up. Check
	// itself kills the agent. A turn that was running ends as failed at the
	// latest when the next runner starts.
	Kill()
	// Events returns the thread's log so far.
	Events(ctx context.Context) ([]core.Event, error)
}

// approve answers a question from an agent with the first option that allows
// what it asks for.
func approve(question json.RawMessage) (json.RawMessage, error) {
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
	// Keep leaves the first host's files as they are and carries on there, for
	// comparison: the agent can then use its own resume or load.
	Keep bool
	// TurnTimeout bounds each turn. The default is 10 minutes.
	TurnTimeout time.Duration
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
	// RestoredIn is the time from the start of the turn until the agent had its
	// session. The prompt with the transcript comes after that.
	RestoredIn time.Duration
	// Transcript is what it was given, if Restored.Path is "seeded".
	Transcript string
	// FactCameBack says that the first answer on the second host has the fact.
	FactCameBack bool
	// Files are in the second host's workspace at the end.
	Files []string
}

// Turn is one turn of the check.
type Turn struct {
	ID     core.TurnID
	Prompt string
	Reply  string
	Tools  []string
	Status string // empty if it has not ended
	Err    string
	Took   time.Duration

	finished int // tool calls
}

// Host is one set of directories, and stands for a machine. It can be sent to a
// runner process as JSON.
type Host struct {
	Agent Agent
	// Root is for the workspaces, and Home is the agent's home directory.
	Root, Home string
	// PID is a file that gets the agent's process id.
	PID string
}

// NewHost makes the directories of a host in dir. files are as in Options.
func NewHost(a Agent, dir string, files []string) (h Host, err error) {
	h = Host{Agent: a, Root: filepath.Join(dir, "workspaces"), Home: filepath.Join(dir, "home"), PID: filepath.Join(dir, "agent.pid")}
	if err := errors.Join(os.MkdirAll(h.Root, 0o700), os.MkdirAll(h.Home, 0o700)); err != nil {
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
		to := filepath.Join(h.Home, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(to), 0o700), os.WriteFile(to, raw, 0o600)); err != nil {
			return h, err
		}
	}
	return h, nil
}

// Runtime starts the agent with this host's home directory, and through a shell
// that notes the process id, so that the agent can be killed from outside.
func (h Host) Runtime(log *slog.Logger) (*acp.Runtime, error) {
	command := append([]string{"/bin/sh", "-c", `echo $$ > "$0" && exec "$@"`, h.PID}, h.Agent.Command...)
	return acp.New(acp.Config{
		Name: h.Agent.Name, Command: command, AuthMethod: h.Agent.AuthMethod, Logger: log,
		Env: h.environ(), Workspace: acp.Dir{Root: h.Root},
	})
}

// environ is the environment of this process with another home, and without
// what would lead the agent to the real one, or to botcore.
func (h Host) environ() []string {
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == "HOME" || strings.HasPrefix(name, "XDG_") || strings.HasPrefix(name, "BOTCORE_")
	})
	return append(env, "HOME="+h.Home)
}

// kill ends the agent and everything it started, as a power cut would. It is
// fine if the agent is gone already.
func (h Host) kill() error {
	raw, err := os.ReadFile(h.PID)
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
func Check(ctx context.Context, a Agent, b Bench, dir string, o Options) (*Report, error) {
	if o.Prompts == nil {
		o.Prompts = prompts
	}
	if o.TurnTimeout == 0 {
		o.TurnTimeout = 10 * time.Minute
	}
	c := &check{Options: o, bench: b, dir: dir, r: &Report{Agent: a, Fact: "heron-" + strings.ToLower(rand.Text()[:6])}}
	err := c.run(ctx)
	// The killed turn has no end until the thread has a new runner.
	if events, eerr := b.Events(context.WithoutCancel(ctx)); eerr == nil {
		for i := range c.r.Turns {
			c.r.Turns[i].fill(events)
		}
	}
	return c.r, err
}

type check struct {
	Options
	bench Bench
	dir   string
	r     *Report
}

func (c *check) run(ctx context.Context) error {
	p := c.Prompts(c.r.Fact)
	one, err := NewHost(c.r.Agent, filepath.Join(c.dir, "host-1"), c.Files)
	if err != nil {
		return err
	}
	if err := c.bench.Use(one); err != nil {
		return err
	}
	running := true
	defer func() {
		if running {
			c.bench.Kill()
		}
	}()
	if err := c.turn(ctx, p.Plant); err != nil {
		return fmt.Errorf("the first turn: %w", err)
	}

	// The second turn, up to where the host is lost.
	turn, err := c.submit(ctx, p.Long)
	if err != nil {
		return err
	}
	err = c.watch(ctx, turn, func(t Turn) bool { return t.finished >= 2 })
	if err == nil && c.last().Status != "" {
		err = fmt.Errorf("it ended as %s: %s", c.last().Status, c.last().Err)
	}
	if err != nil {
		return fmt.Errorf("the second turn could not be killed in the middle, so nothing was tested: %w", err)
	}
	c.bench.Kill()
	running = false
	if err := one.kill(); err != nil {
		return fmt.Errorf("killing the agent: %w", err)
	}
	c.r.KilledMidTurn = true
	two := one
	if !c.Keep {
		if err := os.RemoveAll(filepath.Join(c.dir, "host-1")); err != nil {
			return err
		}
		if two, err = NewHost(c.r.Agent, filepath.Join(c.dir, "host-2"), c.Files); err != nil {
			return err
		}
	}
	if err := c.bench.Use(two); err != nil {
		return err
	}
	running = true
	defer func() { c.r.Files = list(two.Root) }()
	err = c.turn(ctx, p.Recall)
	if eerr := c.restored(ctx); err == nil {
		err = eerr
	}
	if err != nil {
		return fmt.Errorf("the third turn, on the second host: %w", err)
	}
	c.r.FactCameBack = strings.Contains(strings.ToLower(c.last().Reply), c.r.Fact)
	if err := c.turn(ctx, p.Continue); err != nil {
		return fmt.Errorf("the fourth turn: %w", err)
	}
	return nil
}

// restored notes how the last turn's agent got its memory.
func (c *check) restored(ctx context.Context) error {
	events, err := c.bench.Events(ctx)
	if err != nil {
		return err
	}
	var before []core.Event
	var started time.Time
	for _, e := range events {
		if e.Turn != c.last().ID {
			before = append(before, e)
		} else if e.Type == "turn.started" {
			started = e.Time
		} else if e.Type == acp.EventSession {
			_ = json.Unmarshal(e.Data, &c.r.Restored)
			c.r.RestoredIn = e.Time.Sub(started)
		}
	}
	if c.r.Restored.Path != acp.PathSeeded {
		return nil
	}
	c.r.Transcript, err = acp.Transcript(func(yield func(core.Event, error) bool) {
		for _, e := range before {
			if !yield(e, nil) {
				return
			}
		}
	}, 1<<20)
	return err
}

func (c *check) last() Turn { return c.r.Turns[len(c.r.Turns)-1] }

func (c *check) submit(ctx context.Context, prompt string) (core.TurnID, error) {
	id, err := c.bench.Submit(ctx, prompt)
	if err == nil {
		c.r.Turns = append(c.r.Turns, Turn{ID: id, Prompt: prompt})
	}
	return id, err
}

// turn runs a turn to its end, which has to be a good one.
func (c *check) turn(ctx context.Context, prompt string) error {
	id, err := c.submit(ctx, prompt)
	if err != nil {
		return err
	}
	if err := c.watch(ctx, id, func(Turn) bool { return false }); err != nil {
		return err
	}
	if t := c.last(); t.Status != "done" {
		return fmt.Errorf("it %s: %s", t.Status, t.Err)
	}
	return nil
}

// watch follows the last turn until it has ended or enough returns true, and
// answers its questions.
func (c *check) watch(ctx context.Context, id core.TurnID, enough func(Turn) bool) error {
	ctx, cancel := context.WithTimeout(ctx, c.TurnTimeout)
	defer cancel()
	answered := make(map[string]bool)
	for {
		events, err := c.bench.Events(ctx)
		if err != nil {
			return err
		}
		t := &c.r.Turns[len(c.r.Turns)-1]
		t.fill(events)
		if t.Status != "" || enough(*t) {
			return nil
		}
		for _, e := range events {
			var q struct {
				Key      string
				Question struct{ Data json.RawMessage }
			}
			if e.Turn != id || e.Type != "question" || json.Unmarshal(e.Data, &q) != nil || answered[q.Key] {
				continue
			}
			answered[q.Key] = true
			answer, err := approve(q.Question.Data)
			if err == nil {
				err = c.bench.Answer(ctx, id, q.Key, answer)
			}
			if err != nil {
				return fmt.Errorf("answering a question: %w", err)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the turn has not ended: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// fill reads the turn's part of the log.
func (t *Turn) fill(events []core.Event) {
	var said []string
	var calls []acp.ToolCall
	var started time.Time
	for _, e := range events {
		if e.Turn != t.ID {
			continue
		}
		t.Took = e.Time.Sub(started).Round(100 * time.Millisecond)
		switch e.Type {
		case "turn.started":
			started = e.Time
		case "turn.ended":
			var end struct{ Status, Error string }
			_ = json.Unmarshal(e.Data, &end)
			t.Status, t.Err = end.Status, end.Error
		case acp.EventMessage:
			var text acp.Text
			_ = json.Unmarshal(e.Data, &text)
			said = append(said, text.Text)
		case acp.EventToolCall:
			var call acp.ToolCall
			_ = json.Unmarshal(e.Data, &call)
			i := slices.IndexFunc(calls, func(o acp.ToolCall) bool { return o.ID == call.ID })
			if i < 0 {
				calls = append(calls, call)
				continue
			}
			if call.Title != "" {
				calls[i].Title = call.Title
			}
			if call.Status != "" {
				calls[i].Status = call.Status
			}
		}
	}
	t.Reply, t.Tools, t.finished = strings.Join(said, "\n\n"), nil, 0
	for _, call := range calls {
		t.Tools = append(t.Tools, fmt.Sprintf("%s (%s)", call.Title, call.Status))
		if call.Status == "completed" {
			t.finished++
		}
	}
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
	line("  - in %s, with %d bytes of transcript", r.RestoredIn.Round(time.Millisecond), r.Restored.TranscriptBytes)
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
		line("Ended as: %s %s\n", t.Status, t.Err)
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
