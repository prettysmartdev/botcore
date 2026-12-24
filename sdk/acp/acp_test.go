package acp

import (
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
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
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

// fixture is a thread, and a runtime that runs the test agent for it.
type fixture struct {
	*fakeThread
	t    *testing.T
	root string // of the workspaces
}

func newFixture(t *testing.T, change func(*Config), flags ...string) *fixture {
	t.Helper()
	f := &fixture{fakeThread: newFakeThread(), t: t, root: t.TempDir()}
	cfg := Config{
		Name:      "tester",
		Command:   append([]string{testAgent}, flags...),
		Workspace: Dir{Root: f.root},
		Logger:    slog.New(slog.DiscardHandler),
	}
	if change != nil {
		change(&cfg)
	}
	rt, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rt.settle = 10 * time.Millisecond
	f.rt = rt
	t.Cleanup(f.close)
	return f
}

func (f *fixture) turn(text ...string) error {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 20*time.Second)
	defer cancel()
	if err := f.Submit(ctx, strings.Join(text, "\n")); err != nil {
		f.t.Fatal(err)
	}
	err := f.Wait(ctx)
	if ctx.Err() != nil {
		f.t.Fatal("the turn did not end")
	}
	return err
}

func (f *fixture) must(text ...string) {
	f.t.Helper()
	if err := f.turn(text...); err != nil {
		f.t.Fatalf("turn failed: %v", err)
	}
}

// waitFor waits until the log has an event of this type that contains text.
func (f *fixture) waitFor(typ, text string) {
	f.t.Helper()
	timeout := time.After(20 * time.Second)
	for {
		f.mu.Lock()
		found, changed := slices.ContainsFunc(f.events, func(e core.Event) bool {
			return e.Type == typ && strings.Contains(string(e.Data), text)
		}), f.changed
		f.mu.Unlock()
		if found {
			return
		}
		select {
		case <-changed:
		case <-timeout:
			f.t.Fatalf("no %s event with %q", typ, text)
		}
	}
}

// types lists the events of the last turn without its text pieces.
func (f *fixture) types() []string {
	var out []string
	last := f.events[len(f.events)-1].Turn
	for _, e := range f.events {
		if e.Turn == last && e.Type != "step.text" {
			out = append(out, e.Type)
		}
	}
	return out
}

// find decodes the last event of a type.
func find[T any](f *fixture, typ string) T {
	f.t.Helper()
	var v T
	for _, e := range slices.Backward(f.events) {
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
	f := newFixture(t, nil)
	f.must("think hmm", "tool build", "plan ship", "usage 7", "mode fast", "commands", "commands", "say hello", "say bye")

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
	var end struct{ Result Result }
	end = find[struct{ Result Result }](f, "turn.ended")
	if end.Result != (Result{Text: "bye", StopReason: "end_turn"}) {
		t.Errorf("result is %+v", end.Result)
	}
	info := find[SessionInfo](f, EventSession)
	if f.refs[RefSession].Value != info.SessionID || f.refs[RefPrompted].Value != info.SessionID || info.Agent != "testagent" {
		t.Errorf("refs are %v, session is %+v", f.refs, info)
	}

	// The instance is warm, so the next turn has the same session.
	f.must("recall")
	if want := "session " + info.SessionID + ", prompts 2, seeded false, facts []"; f.said() != want {
		t.Errorf("agent said %q, want %q", f.said(), want)
	}
	f.wantTypes("turn.started", EventMessage, EventStop, "turn.ended")
}

func TestMessageIsOneStep(t *testing.T) {
	f := newFixture(t, nil)
	f.must("stream 5 30 part")
	if want := "part1 part2 part3 part4 part5 "; f.said() != want {
		t.Errorf("message is %q, want %q", f.said(), want)
	}
	var streamed string
	steps := map[string]bool{}
	for _, e := range f.events {
		if e.Type == "step.text" {
			var d Text
			_ = json.Unmarshal(e.Data, &d)
			streamed += d.Text
			steps[e.StepKey] = true
		}
	}
	if streamed != f.said() || len(steps) != 1 {
		t.Errorf("streamed %q in %d steps", streamed, len(steps))
	}
}

func TestToolReportsAreStoredWhileTheTurnRuns(t *testing.T) {
	f := newFixture(t, nil)
	if err := f.Submit(t.Context(), "tool one\nhang"); err != nil {
		t.Fatal(err)
	}
	f.waitFor(EventToolCall, "one")
	f.cancel(core.ErrCancelled)
	<-f.ended
}

func TestPermission(t *testing.T) {
	var asked runtime.Question
	answers := []string{`{"option":"maybe"}`, `{"option":"yes"}`}
	f := newFixture(t, nil)
	f.answer = func(q runtime.Question) (runtime.Answer, error) {
		asked = q
		a := answers[0]
		answers = answers[1:]
		return runtime.Answer{Data: json.RawMessage(a)}, nil
	}
	f.must("ask rm -rf")
	if f.said() != "permission: yes" {
		t.Errorf("agent said %q", f.said())
	}
	// The call that needs the permission comes before the question, and a wrong
	// answer makes a second one.
	f.wantTypes("turn.started", EventSession, EventToolCall, "question", "answer", "question", "answer",
		EventMessage, EventStop, "turn.ended")
	var p Permission
	if err := json.Unmarshal(asked.Data, &p); err != nil {
		t.Fatal(err)
	}
	if p.Kind != "permission" || p.ToolCall.Title != "rm -rf" || p.ToolCall.ID == "" || len(p.Options) != 2 || p.Options[0].ID != "yes" {
		t.Errorf("question is %+v", p)
	}
}

func TestPermissionWithoutAnAnswer(t *testing.T) {
	f := newFixture(t, nil)
	limit := &runtime.StepError{Key: "acp/ask/1", Message: "nobody answered within the limit"}
	f.answer = func(runtime.Question) (runtime.Answer, error) { return runtime.Answer{}, limit }
	if err := f.turn("ask deploy"); !errors.Is(err, limit) {
		t.Errorf("turn ended with %v", err)
	}
	if s := find[Stop](f, EventStop); s.Reason != "cancelled" {
		t.Errorf("stop is %+v", s)
	}
	f.must("say still here")
}

func TestCancel(t *testing.T) {
	t.Run("working", func(t *testing.T) {
		f := newFixture(t, nil)
		_ = f.Submit(t.Context(), "hang")
		f.waitFor("step.text", "hanging")
		f.cancel(core.ErrCancelled)
		if err := f.Wait(t.Context()); !errors.Is(err, core.ErrCancelled) {
			t.Errorf("turn ended with %v", err)
		}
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
		f := newFixture(t, nil)
		_ = f.Submit(t.Context(), "ask deploy")
		f.waitFor("question", "deploy")
		f.cancel(core.ErrCancelled)
		if err := f.Wait(t.Context()); !errors.Is(err, core.ErrCancelled) {
			t.Errorf("turn ended with %v", err)
		}
		f.must("say still here")
	})
	t.Run("stubborn", func(t *testing.T) {
		f := newFixture(t, func(c *Config) { c.CancelTimeout = 100 * time.Millisecond }, "-load")
		_ = f.Submit(t.Context(), "remember blue\nstubborn")
		f.waitFor("step.text", "ignoring")
		f.cancel(core.ErrCancelled)
		if err := f.Wait(t.Context()); !errors.Is(err, core.ErrCancelled) {
			t.Errorf("turn ended with %v", err)
		}
		f.must("recall")
		f.wantPath(PathLoad)
		if !strings.Contains(f.said(), "facts [blue]") {
			t.Errorf("agent said %q", f.said())
		}
	})
}

func TestStoringFails(t *testing.T) {
	f := newFixture(t, nil)
	broken := errors.New("broken")
	f.refuse = func(key string) error {
		if key == "acp/session" {
			return nil
		}
		return broken
	}
	// The agent must not work on without a record.
	if err := f.turn("tool one\nhang"); !errors.Is(err, broken) {
		t.Errorf("turn ended with %v", err)
	}
	f.refuse = nil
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
			f := newFixture(t, nil, c.flags...)
			f.must("remember blue", "say noted")
			first := find[SessionInfo](f, EventSession).SessionID
			f.close()
			if c.wipe {
				if err := os.RemoveAll(f.root); err != nil {
					t.Fatal(err)
				}
			}
			before := len(f.events)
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
			if same := info.SessionID == first; same == (c.want == PathSeeded && c.name != "loads an empty session") {
				t.Errorf("session was %s and is %s", first, info.SessionID)
			}
			// What the agent replayed is not stored again.
			for _, e := range f.events[before:] {
				if strings.Contains(string(e.Data), "replayed answer") {
					t.Errorf("stored a replayed message: %s", e.Data)
				}
			}
		})
	}
}

func TestInterruptedTurn(t *testing.T) {
	t.Run("agent dies", func(t *testing.T) {
		f := newFixture(t, nil, "-resume", "-load")
		f.must("remember blue")
		if err := f.turn("remember red", "say working", "crash"); err == nil || !strings.Contains(err.Error(), "exit status 3") {
			t.Errorf("turn ended with %v", err)
		}
		// The same instance starts a new process.
		f.must("recall")
		f.wantPath(PathResume)
		if !strings.Contains(f.said(), "prompts 3") || !strings.Contains(f.said(), "facts [blue; red]") {
			t.Errorf("agent said %q", f.said())
		}
	})
	t.Run("first turn", func(t *testing.T) {
		// No prompt has ended, so only load, which shows what is there, is used.
		f := newFixture(t, nil, "-resume", "-load")
		_ = f.turn("remember blue", "say x", "crash")
		f.must("recall")
		if info := f.wantPath(PathLoad); len(info.Tried) != 1 {
			t.Errorf("tried %q", info.Tried)
		}
	})
	t.Run("runner and workspace lost", func(t *testing.T) {
		f := newFixture(t, nil, "-resume", "-load")
		f.must("remember blue", "write notes.txt hi")
		_ = f.Submit(t.Context(), "remember red\nsay half of it\ntool one\nhang")
		f.waitFor(EventToolCall, "one")
		f.Kill()
		if err := os.RemoveAll(f.root); err != nil {
			t.Fatal(err)
		}
		f.must("recall", "cat notes.txt")
		f.wantPath(PathSeeded)
		said, _ := Transcript((&fakeTurn{th: f.fakeThread}).History(t.Context(), 0), 1000)
		for _, want := range []string{"facts [blue; red]", "prompts 1", "half of it", "[Tool] one (completed)", "was not finished", "notes.txt is missing"} {
			if !strings.Contains(said, want) {
				t.Errorf("the log lacks %q:\n%s", want, said)
			}
		}
	})
}

func TestFailedPromptKeepsTheTranscriptForTheNext(t *testing.T) {
	f := newFixture(t, nil)
	f.must("remember blue")
	f.close()
	if err := f.turn("fail out of credit"); err == nil || !strings.Contains(err.Error(), "out of credit") {
		t.Errorf("turn ended with %v", err)
	}
	f.must("say ok")
	f.wantPath(PathSeeded)
	f.must("say warm")
	f.wantTypes("turn.started", EventMessage, EventStop, "turn.ended")
}

func TestAgentThatCannotStart(t *testing.T) {
	for _, c := range []struct {
		name, want string
		change     func(*Config)
		flags      []string
	}{
		{"no such command", "starting the agent", func(c *Config) { c.Command = []string{"/does/not/exist"} }, nil},
		{"wrong version", "version 7 of ACP", nil, []string{"-protocol", "7"}},
		{"needs a login", "needs a login or a key", nil, []string{"-auth"}},
		{"ends at once", "the agent process ended (exit status 1)", func(c *Config) { c.Command = []string{"sh", "-c", "exit 1"} }, nil},
		{"never answers", "did not answer within", func(c *Config) {
			c.Command, c.StartTimeout = []string{"sleep", "60"}, 100*time.Millisecond
		}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, c.change, c.flags...)
			if err := f.turn("say hi"); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("turn ended with %v", err)
			}
		})
	}
	f := newFixture(t, func(c *Config) { c.AuthMethod = "test" }, "-auth")
	f.must("say hi")
}

func TestClientOffersNoFiles(t *testing.T) {
	f := newFixture(t, nil)
	f.must("fs")
	if !strings.Contains(f.said(), "-32601") {
		t.Errorf("agent said %q", f.said())
	}
}

func TestCloseEndsTheProcessGroup(t *testing.T) {
	// The shell's child ignores the end of its input, and so does the agent.
	f := newFixture(t, func(c *Config) {
		c.Command = []string{"sh", "-c", "sleep 300 & echo $! >&2; exec " + testAgent + " -stay"}
	})
	var log logBuffer
	f.rt.cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
	f.must("say hi")
	proc := f.sess.agent.proc
	start := time.Now()
	f.close()
	if took := time.Since(start); took > 3*stopWait {
		t.Errorf("closing took %s", took)
	}
	select {
	case <-proc.exited:
	default:
		t.Error("the agent still runs")
	}
	_, line, _ := strings.Cut(log.String(), "line=")
	pid := strings.Fields(line)[0]
	for range 100 {
		stat, err := os.ReadFile("/proc/" + pid + "/stat")
		if err != nil || strings.Contains(string(stat), ") Z ") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("the agent's child still runs")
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
	hosts := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	host := func(f *fixture, i int) {
		f.rt.cfg.Workspace = copies{Dir: Dir{Root: hosts[i]}, shared: shared}
	}
	f := newFixture(t, nil, "-load")
	host(f, 0)
	f.must("remember blue")
	refs, err := f.sess.Pause(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f.refs["copy"] = runtime.Ref{Value: refs["copy"], Seq: int64(len(f.events))}
	f.close()

	// A second host has the agent's own session, and nothing is missing.
	host(f, 1)
	f.must("remember red", "say on two")
	if info := f.wantPath(PathLoad); info.TranscriptBytes != 0 {
		t.Errorf("session is %+v", info)
	}

	// It dies without a pause, so the copy is older than the log. The agent
	// hears what it missed.
	f.Submit(t.Context(), "hang")
	f.Kill()
	host(f, 2)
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
	f := newFixture(t, nil)
	if err := f.submit(t.Context(), core.Message{Role: "child", Text: `{"thread_id":"t9","status":"done","result":"\nsay got it"}`}); err != nil {
		t.Fatal(err)
	}
	if err := f.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.said() != "got it" {
		t.Errorf("agent said %q", f.said())
	}
}
