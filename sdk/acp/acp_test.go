package acp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

var testAgent string

// helperEnv is set in the process that TestAgentDiesWithItsRunner kills.
const helperEnv = "BOTCORE_ACP_TEST_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) != "" {
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "acptest")
	if err != nil {
		panic(err)
	}
	testAgent = filepath.Join(dir, "testagent")
	out, err := exec.Command("go", "build", "-o", testAgent, "./testagent").CombinedOutput()
	if err != nil {
		os.Stderr.Write(out)
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// fixture is a thread on the stand-in for botcore, and a runner with a runtime
// that runs the test agent.
type fixture struct {
	*runtimetest.Thread
	t    *testing.T
	cfg  Config
	wrap func(*Runtime) runtime.Runtime // changes the runtime; optional
	// How long the runtime collects reports before it stores them.
	settle time.Duration
}

type change struct {
	cfg   func(*Config)
	bench runtimetest.Config
	wrap  func(*Runtime) runtime.Runtime
	// settle is 10 ms unless it is set. A test that expects reports to be
	// stored as one needs more: between two of them, a busy machine can keep
	// the agent waiting for longer than that.
	settle time.Duration
}

func newFixture(t *testing.T, c change, flags ...string) *fixture {
	t.Helper()
	f := &fixture{t: t, wrap: c.wrap, settle: cmp.Or(c.settle, 10*time.Millisecond), cfg: Config{
		Name:      "tester",
		Command:   append([]string{testAgent}, flags...),
		Workspace: Dir{Root: t.TempDir()},
		Logger:    slog.New(slog.DiscardHandler),
	}}
	if c.cfg != nil {
		c.cfg(&f.cfg)
	}
	c.bench.Logger = slog.New(slog.DiscardHandler)
	f.Thread = runtimetest.Start(t, f.runtime(), c.bench)
	return f
}

func (f *fixture) runtime() runtime.Runtime {
	f.t.Helper()
	rt, err := New(f.cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	rt.settle = f.settle
	if f.wrap != nil {
		return f.wrap(rt)
	}
	return rt
}

// restart loses the runner and its agent, and starts another.
func (f *fixture) restart() {
	f.t.Helper()
	f.Kill()
	f.StartRunner(f.runtime())
}

// submit sends the lines as one text.
func (f *fixture) submit(lines ...string) core.TurnID { return f.Submit(strings.Join(lines, "\n")) }

func (f *fixture) end(turn core.TurnID, want string) runtimetest.End {
	f.t.Helper()
	end := f.Wait(turn)
	if end.Status != want {
		f.t.Fatalf("the turn ended as %s (%s), want %s", end.Status, end.Error, want)
	}
	return end
}

func (f *fixture) must(lines ...string) {
	f.t.Helper()
	f.end(f.submit(lines...), runtimetest.Done)
}

// fails runs a turn that has to fail with an error that contains want.
func (f *fixture) fails(want string, lines ...string) {
	f.t.Helper()
	if end := f.end(f.submit(lines...), runtimetest.Failed); !strings.Contains(end.Error, want) {
		f.t.Errorf("the turn failed with %q, want %q", end.Error, want)
	}
}

// types lists the events of the last turn without its text pieces.
func (f *fixture) types() []string {
	var out []string
	events := f.Events()
	for _, e := range events {
		if e.Turn == events[len(events)-1].Turn && e.Type != "step.text" {
			out = append(out, e.Type)
		}
	}
	return out
}

// find decodes the last event of a type.
func find[T any](f *fixture, typ string) T {
	f.t.Helper()
	var v T
	for _, e := range slices.Backward(f.Events()) {
		if e.Type == typ {
			if err := json.Unmarshal(e.Data, &v); err != nil {
				f.t.Fatal(err)
			}
			return v
		}
	}
	f.t.Fatalf("no %s event", typ)
	return v
}

func (f *fixture) said() string { f.t.Helper(); return find[Text](f, EventMessage).Text }

func (f *fixture) wantTypes(want ...string) {
	f.t.Helper()
	if got := f.types(); !slices.Equal(got, want) {
		f.t.Errorf("events are\n%v, want\n%v", got, want)
	}
}

// wantNoRefs checks that no event has the value of a ref, or one of the others.
func (f *fixture) wantNoRefs(others ...string) {
	f.t.Helper()
	for _, r := range f.Refs() {
		others = append(others, r.Value)
	}
	for _, e := range f.Events() {
		for _, v := range others {
			if v != "" && strings.Contains(string(e.Data), v) {
				f.t.Errorf("an event has the value of the ref %q: %s %s", v, e.Type, e.Data)
			}
		}
	}
}

func (f *fixture) wantPath(want string) SessionInfo {
	f.t.Helper()
	info := find[SessionInfo](f, EventSession)
	if info.Path != want {
		f.t.Errorf("path is %q, want %q (tried %q)", info.Path, want, info.Tried)
	}
	return info
}

func TestNewChecksItsConfig(t *testing.T) {
	good := Config{Name: "a", Command: []string{"b"}, Workspace: Dir{Root: "c"}}
	if _, err := New(good); err != nil {
		t.Error(err)
	}
	for name, change := range map[string]func(*Config){
		"name":      func(c *Config) { c.Name = "" },
		"command":   func(c *Config) { c.Command = nil },
		"workspace": func(c *Config) { c.Workspace = nil },
		"root":      func(c *Config) { c.Workspace = Dir{} },
		"limit":     func(c *Config) { c.TranscriptLimit = -1 },
	} {
		bad := good
		change(&bad)
		if _, err := New(bad); err == nil {
			t.Errorf("a wrong %s was accepted", name)
		}
	}
}

func TestTurnIsStored(t *testing.T) {
	f := newFixture(t, change{settle: time.Hour})
	turn := f.submit("think hmm", "tool build", "plan ship", "usage 7", "mode fast", "commands", "commands", "say hello", "say bye")
	end := f.end(turn, runtimetest.Done)

	f.wantTypes("turn.started", EventSession, EventThinking, EventToolCall, EventPlan, EventUsage, EventMode,
		ExtensionPrefix+"available_commands_update", EventMessage, EventMessage, EventStop, "turn.ended")
	f.wantPath(PathNew)
	if c := find[ToolCall](f, EventToolCall); c.Title != "build" || c.Status != "completed" ||
		string(c.Input) != `{"arg":"build"}` || string(c.Output) != "\"did build \uFFFD\"" {
		t.Errorf("tool call is %+v, input %s, output %s", c, c.Input, c.Output)
	}
	if u := find[Usage](f, EventUsage); u.Used != 7 || u.Size != 1000 {
		t.Errorf("usage is %+v", u)
	}
	if s := find[Stop](f, EventStop); s.Reason != "end_turn" || !strings.Contains(string(s.Usage), `"totalTokens":3`) {
		t.Errorf("stop is %+v", s)
	}
	if want := `{"text":"bye","stop_reason":"end_turn"}`; string(end.Result) != want {
		t.Errorf("result is %s, want %s", end.Result, want)
	}
	for _, s := range f.Steps(turn) {
		if s.Effect != runtime.Once || s.State != "done" || s.Attempts != 1 {
			t.Errorf("step is %+v", s)
		}
	}
	info := find[SessionInfo](f, EventSession)
	refs := f.Refs()
	session := refs[RefSession].Value
	if session == "" || refs[RefPrompted].Value != session || info.Agent != "testagent" {
		t.Errorf("refs are %v, session is %+v", refs, info)
	}

	// The instance is warm, so the next turn has the same session.
	f.must("recall")
	if want := "prompts 2, seeded false, facts []"; f.said() != want {
		t.Errorf("agent said %q, want %q", f.said(), want)
	}
	f.wantTypes("turn.started", EventMessage, EventStop, "turn.ended")
	f.wantNoRefs()
}

func TestMessageIsOneStep(t *testing.T) {
	f := newFixture(t, change{})
	f.must("stream 4 400 part")
	if want := "part1 part2 part3 part4 "; f.said() != want {
		t.Errorf("message is %q, want %q", f.said(), want)
	}
	var streamed string
	pieces, steps := 0, map[string]bool{}
	for _, e := range f.Events() {
		if e.Type == "step.text" {
			var d Text
			_ = json.Unmarshal(e.Data, &d)
			streamed += d.Text
			pieces++
			steps[e.StepKey] = true
		}
	}
	// The first piece is stored after a second, while the agent still writes.
	if streamed != f.said() || len(steps) != 1 || pieces < 2 {
		t.Errorf("streamed %q in %d pieces and %d steps", streamed, pieces, len(steps))
	}
}

func TestToolReportsAreStoredWhileTheTurnRuns(t *testing.T) {
	f := newFixture(t, change{})
	turn := f.submit("tool one", "hang")
	f.WaitEvent(turn, EventToolCall)
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
}

func TestPermission(t *testing.T) {
	f := newFixture(t, change{})
	turn := f.submit("ask rm -rf")
	q := f.Question(turn)
	f.Answer(turn, q.Key, PermissionAnswer{Option: "maybe"})
	again := f.Question(turn)
	f.Answer(turn, again.Key, PermissionAnswer{Option: "yes"})
	f.end(turn, runtimetest.Done)
	if f.said() != "permission: yes" {
		t.Errorf("agent said %q", f.said())
	}
	// The call that needs the permission comes before the question, and a wrong
	// answer makes a second one.
	f.wantTypes("turn.started", EventSession, EventToolCall, "question", "answer", "question", "answer",
		EventMessage, EventStop, "turn.ended")
	var p Permission
	if err := json.Unmarshal(q.Data, &p); err != nil {
		t.Fatal(err)
	}
	if p.Kind != "permission" || p.ToolCall.Title != "rm -rf" || p.ToolCall.ID == "" || len(p.Options) != 2 || p.Options[0].ID != "yes" {
		t.Errorf("question is %+v", p)
	}
}

func TestPermissionWithoutAnAnswer(t *testing.T) {
	f := newFixture(t, change{bench: runtimetest.Config{AskLimit: 50 * time.Millisecond}})
	f.fails("its question got no answer", "ask deploy")
	if s := find[Stop](f, EventStop); s.Reason != "cancelled" {
		t.Errorf("stop is %+v", s)
	}
	f.must("say still here")
}

func TestCancel(t *testing.T) {
	t.Run("working", func(t *testing.T) {
		f := newFixture(t, change{})
		turn := f.submit("tool one", "hang")
		// Its message is stored after a second.
		f.WaitEvent(turn, "step.text")
		f.Cancel(turn)
		f.end(turn, runtimetest.Cancelled)
		// What the agent says after the cancel is still stored.
		if f.said() != "stopping" {
			t.Errorf("last message is %q", f.said())
		}
		if s := find[Stop](f, EventStop); s.Reason != "cancelled" {
			t.Errorf("stop is %+v", s)
		}
		f.must("recall")
		if !strings.Contains(f.said(), "prompts 2") {
			t.Errorf("the session did not survive: %q", f.said())
		}
	})
	t.Run("asking", func(t *testing.T) {
		f := newFixture(t, change{})
		turn := f.submit("ask deploy")
		f.Question(turn)
		f.Cancel(turn)
		f.end(turn, runtimetest.Cancelled)
		f.must("say still here")
	})
	t.Run("stubborn", func(t *testing.T) {
		f := newFixture(t, change{cfg: func(c *Config) { c.CancelTimeout = 100 * time.Millisecond }}, "-load")
		turn := f.submit("remember blue", "stubborn")
		f.WaitEvent(turn, "step.text")
		f.Cancel(turn)
		f.end(turn, runtimetest.Cancelled)
		f.must("recall")
		f.wantPath(PathLoad)
		if !strings.Contains(f.said(), "facts [blue]") {
			t.Errorf("agent said %q", f.said())
		}
	})
}

// forgetful is the runtime on a botcore that can't store the steps of a turn's
// prompt while broken is set.
type forgetful struct {
	*Runtime
	broken *atomic.Bool
}

type forgetfulSession struct {
	*session
	broken *atomic.Bool
}

type forgetfulTurn struct {
	runtime.Turn
	broken *atomic.Bool
}

func (f forgetful) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := f.open(ctx, th)
	if err != nil {
		return nil, err
	}
	return forgetfulSession{s, f.broken}, nil
}

func (s forgetfulSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	return s.session.RunTurn(ctx, forgetfulTurn{t, s.broken})
}

func (t forgetfulTurn) Step(ctx context.Context, key string, e runtime.Effect, fn runtime.StepFunc) (json.RawMessage, error) {
	v, err := t.Turn.Step(ctx, key, e, fn)
	if err != nil || key == "acp/session" || !t.broken.Load() {
		return v, err
	}
	return nil, errors.New("the store is broken")
}

func TestStoringFails(t *testing.T) {
	var broken atomic.Bool
	f := newFixture(t, change{wrap: func(rt *Runtime) runtime.Runtime { return forgetful{rt, &broken} }})
	// The agent must not work on without a record.
	broken.Store(true)
	f.fails("the store is broken", "tool one", "hang")
	broken.Store(false)
	f.must("say ok")
}

func TestRestoreOrder(t *testing.T) {
	for _, c := range []struct {
		name  string
		flags []string
		wipe  bool // lose the agent's files between the turns
		want  string
		tried int
	}{
		{"resume first", []string{"-resume", "-load"}, false, PathResume, 0},
		{"load", []string{"-load"}, false, PathLoad, 0},
		{"offers neither", nil, false, PathSeeded, 0},
		{"files gone", []string{"-resume", "-load"}, true, PathSeeded, 2},
		{"loads an empty session", []string{"-load", "-amnesia"}, true, PathSeeded, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, change{}, c.flags...)
			f.must("remember blue", "say noted")
			first := f.Refs()[RefSession].Value
			f.Kill()
			if c.wipe {
				if err := os.RemoveAll(f.cfg.Workspace.(Dir).Root); err != nil {
					t.Fatal(err)
				}
			}
			f.StartRunner(f.runtime())
			before := len(f.Events())
			f.must("recall")
			info := f.wantPath(c.want)
			if len(info.Tried) != c.tried {
				t.Errorf("tried %q", info.Tried)
			}
			if !strings.Contains(f.said(), "facts [blue]") {
				t.Errorf("agent said %q", f.said())
			}
			if seeded := strings.Contains(f.said(), "seeded true"); seeded != (c.want == PathSeeded) || seeded != (info.TranscriptBytes > 0) {
				t.Errorf("agent said %q after %+v", f.said(), info)
			}
			now := f.Refs()[RefSession].Value
			if same := now == first; same == (c.want == PathSeeded && c.name != "loads an empty session") {
				t.Errorf("session was %s and is %s", first, now)
			}
			f.wantNoRefs(first)
			// What the agent replayed is not stored again.
			for _, e := range f.Events()[before:] {
				if strings.Contains(string(e.Data), "replayed answer") {
					t.Errorf("stored a replayed message: %s", e.Data)
				}
			}
		})
	}
}

func TestInterruptedTurn(t *testing.T) {
	t.Run("agent dies", func(t *testing.T) {
		f := newFixture(t, change{}, "-resume", "-load")
		f.must("remember blue")
		f.fails("exit status 3", "remember red", "say working", "crash")
		// The same instance starts a new process.
		f.must("recall")
		f.wantPath(PathResume)
		if !strings.Contains(f.said(), "prompts 3") || !strings.Contains(f.said(), "facts [blue; red]") {
			t.Errorf("agent said %q", f.said())
		}
	})
	t.Run("first turn", func(t *testing.T) {
		// No prompt has ended, so only load, which shows what is there, is used.
		f := newFixture(t, change{}, "-resume", "-load")
		f.fails("exit status 3", "remember blue", "say x", "crash")
		f.must("recall")
		if info := f.wantPath(PathLoad); len(info.Tried) != 1 {
			t.Errorf("tried %q", info.Tried)
		}
	})
	t.Run("runner and workspace lost", func(t *testing.T) {
		f := newFixture(t, change{}, "-resume", "-load")
		f.must("remember blue", "write notes.txt hi")
		lost := f.submit("remember red", "say half of it", "tool one", "hang")
		f.WaitEvent(lost, EventToolCall)
		f.Kill()
		if err := os.RemoveAll(f.cfg.Workspace.(Dir).Root); err != nil {
			t.Fatal(err)
		}
		f.StartRunner(f.runtime())
		f.end(lost, runtimetest.Failed)
		f.must("recall", "cat notes.txt")
		f.wantPath(PathSeeded)
		said, _ := Transcript(seq(f.Events()), 1000)
		for _, want := range []string{"facts [blue; red]", "prompts 1", "half of it", "[Tool] one (completed)", "was not finished", "notes.txt is missing"} {
			if !strings.Contains(said, want) {
				t.Errorf("the log lacks %q:\n%s", want, said)
			}
		}
	})
}

func TestFailedPromptKeepsTheTranscriptForTheNext(t *testing.T) {
	f := newFixture(t, change{})
	f.must("remember blue")
	f.restart()
	f.fails("out of credit", "fail out of credit")
	f.must("say ok")
	f.wantPath(PathSeeded)
	f.must("say warm")
	f.wantTypes("turn.started", EventMessage, EventStop, "turn.ended")
}

func TestAgentThatCannotStart(t *testing.T) {
	for _, c := range []struct {
		name, want string
		cfg        func(*Config)
		flags      []string
	}{
		{"no such command", "starting the agent: /does/not/exist: there is no such program, or no such directory", func(c *Config) { c.Command = []string{"/does/not/exist"} }, nil},
		{"no such command on the path", "starting the agent: does-not-exist: there is no such program", func(c *Config) { c.Command = []string{"does-not-exist"} }, nil},
		{"not a program", "starting the agent: /etc/passwd: it may not be run", func(c *Config) { c.Command = []string{"/etc/passwd"} }, nil},
		{"wrong version", "version 7 of ACP", nil, []string{"-protocol", "7"}},
		{"needs a login", "needs a login or a key", nil, []string{"-auth"}},
		{"ends at once", "the agent process ended (exit status 1)", func(c *Config) { c.Command = []string{"sh", "-c", "exit 1"} }, nil},
		{"never answers", "did not answer within", func(c *Config) {
			c.Command, c.StartTimeout = []string{"sleep", "60"}, 100*time.Millisecond
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			newFixture(t, change{cfg: c.cfg}, c.flags...).fails(c.want, "say hi")
		})
	}
	newFixture(t, change{cfg: func(c *Config) { c.AuthMethod = "test" }}, "-auth").must("say hi")
}

func TestClientOffersNoFiles(t *testing.T) {
	f := newFixture(t, change{})
	f.must("fs")
	if !strings.Contains(f.said(), "-32601") {
		t.Errorf("agent said %q", f.said())
	}
}

func TestCloseEndsTheProcessGroup(t *testing.T) {
	// The agent and the shell's child both ignore the end of their input.
	var log logBuffer
	f := newFixture(t, change{cfg: func(c *Config) {
		c.Command = []string{"sh", "-c", "sleep 300 & echo $! $$ >&2; exec " + testAgent + " -stay"}
		c.Logger = slog.New(slog.NewTextHandler(&log, nil))
	}})
	f.must("say hi")
	start := time.Now()
	f.Stop()
	if took := time.Since(start); took > 3*stopWait {
		t.Errorf("closing took %s", took)
	}
	_, line, _ := strings.Cut(log.String(), "line=\"")
	pids, _, _ := strings.Cut(line, "\"")
	if len(strings.Fields(pids)) != 2 {
		t.Fatalf("no process ids in the log: %s", log.String())
	}
	for _, pid := range strings.Fields(pids) {
		waitGone(t, pid)
	}
}

// waitGone waits until a process has ended.
func waitGone(t *testing.T, pid string) {
	t.Helper()
	for range 6000 {
		if exec.Command("kill", "-0", pid).Run() != nil {
			return
		}
		if stat, _ := os.ReadFile("/proc/" + pid + "/stat"); strings.Contains(string(stat), ") Z ") {
			return // dead, and nobody has asked how
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("process %s still runs", pid)
}

type logBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// copies is a Workspace that keeps the thread's directory in shared storage.
type copies struct {
	Dir
	shared string
}

func (c copies) Open(ctx context.Context, th runtime.Thread) (Place, error) {
	p, err := c.Dir.Open(ctx, th)
	ref, ok := th.Refs["copy"]
	if err != nil || !ok {
		return p, err
	}
	p.AsOf = ref.Seq
	return p, os.CopyFS(p.Dir, os.DirFS(ref.Value))
}

func (c copies) Save(_ context.Context, _ runtime.Thread, p Place) (map[string]string, error) {
	to, err := os.MkdirTemp(c.shared, "copy")
	if err != nil {
		return nil, err
	}
	return map[string]string{"copy": to}, os.CopyFS(to, os.DirFS(p.Dir))
}

func TestWorkspaceBringsTheSessionAlong(t *testing.T) {
	shared := t.TempDir()
	f := newFixture(t, change{cfg: func(c *Config) {
		c.Workspace = copies{Dir: Dir{Root: t.TempDir()}, shared: shared}
	}}, "-load")
	move := func() {
		f.cfg.Workspace = copies{Dir: Dir{Root: t.TempDir()}, shared: shared}
		f.StartRunner(f.runtime())
	}
	f.must("remember blue")
	f.Stop()

	// A second host has the agent's own session, and nothing is missing.
	move()
	f.must("remember red", "say on two")
	if info := f.wantPath(PathLoad); info.TranscriptBytes != 0 {
		t.Errorf("session is %+v", info)
	}

	// It dies without a pause, so the copy is older than the log. The agent
	// hears what it missed.
	turn := f.submit("tool x", "hang")
	f.WaitEvent(turn, EventToolCall)
	f.Kill()
	move()
	f.end(turn, runtimetest.Failed)
	f.must("recall")
	if info := f.wantPath(PathLoad); info.TranscriptBytes == 0 {
		t.Errorf("session is %+v", info)
	}
	if !strings.Contains(f.said(), "facts [blue; red]") {
		t.Errorf("agent said %q", f.said())
	}
	// Once told, it isn't told again.
	f.must("recall")
	if strings.Count(f.said(), "red") != 1 {
		t.Errorf("agent said %q", f.said())
	}
}

func TestPausedBeforeItCaughtUp(t *testing.T) {
	shared := t.TempDir()
	workspace := func() Workspace { return copies{Dir: Dir{Root: t.TempDir()}, shared: shared} }
	f := newFixture(t, change{cfg: func(c *Config) { c.Workspace = workspace() }}, "-load")
	move := func() { f.cfg.Workspace = workspace(); f.StartRunner(f.runtime()) }
	f.must("remember blue")
	f.Stop()
	move()
	f.must("remember red")
	f.Kill()

	// The prompt with what the agent missed fails, and the copy that is made
	// then is newer than what the agent is known to know.
	move()
	f.fails("no credit", "fail no credit")
	f.Stop()
	if f.Refs()[RefBehind].Value == "" {
		t.Error("the thread does not say that its agent is behind")
	}
	move()
	f.must("recall")
	if !strings.Contains(f.said(), "blue; red") || find[SessionInfo](f, EventSession).TranscriptBytes == 0 {
		t.Errorf("agent said %q", f.said())
	}
	f.Stop()
	if v := f.Refs()[RefBehind].Value; v != "" {
		t.Errorf("the thread still says that its agent is behind: %q", v)
	}
}

func TestDeletedThread(t *testing.T) {
	f := newFixture(t, change{})
	f.must("write notes.txt hi")
	dir := filepath.Join(f.cfg.Workspace.(Dir).Root, string(f.ID()))
	if _, err := os.Stat(filepath.Join(dir, "notes.txt")); err != nil {
		t.Fatal(err)
	}
	f.Delete()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("the directory is still there: %v", err)
	}
}

func TestDir(t *testing.T) {
	d := Dir{Root: t.TempDir()}
	for _, id := range []string{"", ".", "..", "../x", "a/b", "/etc"} {
		if _, err := d.Open(t.Context(), runtime.Thread{ID: core.ThreadID(id)}); err == nil {
			t.Errorf("Open accepted the thread id %q", id)
		}
		if err := d.Delete(t.Context(), runtime.Thread{ID: core.ThreadID(id)}); err == nil {
			t.Errorf("Delete accepted the thread id %q", id)
		}
	}
	rt, err := New(Config{Name: "a", Command: []string{"b"}, Workspace: d})
	if err != nil {
		t.Fatal(err)
	}
	th := runtime.Thread{ID: "th-1"}
	p, err := d.Open(t.Context(), th)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // the notice can come twice
		if err := rt.Deleted(t.Context(), th); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(p.Dir); !os.IsNotExist(err) {
		t.Errorf("the directory is still there: %v", err)
	}
}

func TestRenderInput(t *testing.T) {
	for _, c := range []struct{ role, text, want string }{
		{"user", "hi", "hi"},
		{"system", "hi", "Message from system:\nhi"},
		{"child", `{"thread_id":"t9","status":"done","result":"42"}`,
			"The child thread t9 of this conversation has finished. Its status is \"done\".\nResult:\n42"},
		{"child", `{"thread_id":"t9","status":"failed","result":null,"error":"boom"}`,
			"The child thread t9 of this conversation has finished. Its status is \"failed\".\nError: boom"},
		{"child", `odd`, "A child thread of this conversation has finished:\nodd"},
	} {
		if got := renderInput(core.Message{Role: c.role, Text: c.text}); got != c.want {
			t.Errorf("%s %s renders as\n%s, want\n%s", c.role, c.text, got, c.want)
		}
	}
}

func TestChildResultReachesTheAgent(t *testing.T) {
	f := newFixture(t, change{})
	f.end(f.SubmitMessages(core.Message{Role: "child", Text: `{"thread_id":"t9","status":"done","result":"\nsay got it"}`}), runtimetest.Done)
	if f.said() != "got it" {
		t.Errorf("agent said %q", f.said())
	}
}
