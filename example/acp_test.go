//go:build unix

package example_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The tests in this file run the ACP runtime in runner processes, with the
// test agent of sdk/acp/testagent, whose prompts say what it does. It is a
// stand-in: how well a real agent carries on is for TestACPRealAgents to show.

var acpBuild struct {
	sync.Once
	err error
}

// acpBinaries builds the ACP runner and the test agent once per test run.
func acpBinaries(t *testing.T) (runner, agent string) {
	t.Helper()
	botcore, _ := binaries(t)
	dir := filepath.Dir(botcore)
	runner, agent = filepath.Join(dir, "acprunner"), filepath.Join(dir, "testagent")
	acpBuild.Do(func() {
		for _, b := range []struct{ out, dir, pkg string }{
			{runner, ".", "./cmd/acprunner"},
			// From its own module: the example doesn't use the ACP library itself.
			{agent, "../sdk", "./acp/testagent"},
		} {
			cmd := exec.Command("go", "build", "-o", b.out, b.pkg)
			cmd.Dir = b.dir
			if out, err := cmd.CombinedOutput(); err != nil {
				acpBuild.err = fmt.Errorf("building %s: %v\n%s", b.pkg, err, out)
				return
			}
		}
	})
	if acpBuild.err != nil {
		t.Fatal(acpBuild.err)
	}
	return runner, agent
}

// acpHost is a machine: a runner process, its agents and its workspaces.
type acpHost struct {
	t     *testing.T
	proc  *proc
	root  string
	trace string // what the host's agents were sent; see the test agent
}

type acpOptions struct {
	agent  string // the test agent's flags
	root   string // the workspaces of an earlier runner; optional
	shared string
	idle   time.Duration
}

func (e *env) acpHost(o acpOptions) *acpHost {
	e.t.Helper()
	runner, agent := acpBinaries(e.t)
	if o.root == "" {
		o.root = e.t.TempDir()
	}
	h := &acpHost{t: e.t, root: o.root, trace: filepath.Join(e.t.TempDir(), "trace")}
	settings := []string{
		"BOTCORE_URL=" + e.urls[0], "BOTCORE_TOKEN=" + token,
		"EXAMPLE_ACP_COMMAND=" + strings.Join([]string{agent, "-trace", h.trace, o.agent}, " "),
		"EXAMPLE_ACP_ROOT=" + o.root, "EXAMPLE_ACP_SHARED=" + o.shared,
	}
	if o.idle != 0 {
		settings = append(settings, "EXAMPLE_ACP_IDLE="+o.idle.String())
	}
	h.proc = e.acpRunner(runner, settings)
	return h
}

func (e *env) acpRunner(path string, settings []string, args ...string) *proc {
	n := len(e.runners)
	p := &proc{name: fmt.Sprintf("acprunner-%d", n), path: path, args: args, env: settings,
		log: filepath.Join(e.dir, fmt.Sprintf("acprunner-%d.log", n))}
	p.run(e.t)
	e.runners = append(e.runners, p)
	return p
}

// sent returns what the host's agents were sent of one kind: "prompt" (its last
// block), "cancel" or "permission cancelled", and "start" for their process ids.
func (h *acpHost) sent(kind string) []string {
	h.t.Helper()
	raw, err := os.ReadFile(h.trace)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		h.t.Fatal(err)
	}
	var out []string
	for line := range strings.Lines(string(raw)) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), kind+` "`); ok {
			text, err := strconv.Unquote(`"` + v)
			if err != nil {
				h.t.Fatalf("trace line %q: %v", line, err)
			}
			out = append(out, text)
		}
	}
	return out
}

// crash kills the runner and its agents, and returns when all are gone. The
// runner is not started again.
func (h *acpHost) crash() {
	h.t.Helper()
	h.proc.stop()
	for _, s := range h.sent("start") {
		pid, err := strconv.Atoi(s)
		if err != nil || pid < 2 {
			h.t.Fatalf("%q is no process id", s)
		}
		// On Linux the agent has died with its runner.
		for deadline := time.Now().Add(5 * time.Second); syscall.Kill(pid, syscall.SIGKILL) == nil && time.Now().Before(deadline); {
			if stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); strings.Contains(string(stat), ") Z ") {
				break // dead, and nobody has asked how
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// shutDown stops the runner as a deploy would, and waits until it has ended.
func (h *acpHost) shutDown() {
	h.t.Helper()
	h.proc.mu.Lock()
	h.proc.stopped = true
	err := h.proc.cmd.Process.Signal(syscall.SIGTERM)
	h.proc.mu.Unlock()
	if err != nil {
		h.t.Fatal(err)
	}
	select {
	case <-h.proc.done:
	case <-time.After(20 * time.Second):
		h.t.Fatal("the runner did not stop within 20 seconds")
	}
}

// acpThread is a thread of the runtime "acp", as a client sees it.
type acpThread struct {
	t   *testing.T
	ctx context.Context
	c   *client.Client
	id  core.ThreadID
}

func (e *env) acpThread(ctx context.Context) *acpThread {
	id, _ := newThread(ctx, e.t, e.client(0), "acp")
	return &acpThread{e.t, ctx, e.client(0), id}
}

func (th *acpThread) submit(lines ...string) core.TurnID {
	th.t.Helper()
	return must(th.c.Submit(th.ctx, th.id, client.Input{Text: strings.Join(lines, "\n")}))(th.t).Turn
}

// end waits for a turn's end and returns its events and its error.
func (th *acpThread) end(turn core.TurnID, want string) (own []core.Event, reason string) {
	th.t.Helper()
	evs, data := wantEnd(th.ctx, th.t, th.c, th.id, turn, want)
	_ = json.Unmarshal(data["error"], &reason)
	return ofTurn(evs, turn), reason
}

func (th *acpThread) must(lines ...string) []core.Event {
	th.t.Helper()
	evs, _ := th.end(th.submit(lines...), "done")
	return evs
}

// until polls the log until a turn has what is wanted.
func (th *acpThread) until(turn core.TurnID, what string, ok func(own []core.Event) bool) []core.Event {
	th.t.Helper()
	for {
		own := ofTurn(must(readLog(th.ctx, th.c, th.id))(th.t), turn)
		if ok(own) {
			return own
		}
		if _, data, n := turnEnd(own, turn); n > 0 {
			th.t.Fatalf("turn %s ended (%s) without %s", turn, data["error"], what)
		}
		select {
		case <-th.ctx.Done():
			th.t.Fatalf("turn %s: timed out waiting for %s", turn, what)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// question waits for a question and returns its key.
func (th *acpThread) question(turn core.TurnID) string {
	th.t.Helper()
	own := th.until(turn, "a question", func(own []core.Event) bool { return len(ofType(own, "question")) > 0 })
	return decode[struct{ Key string }](th.t, ofType(own, "question")[0]).Key
}

func ofTurn(evs []core.Event, turn core.TurnID) []core.Event {
	return slices.DeleteFunc(slices.Clone(evs), func(e core.Event) bool { return e.Turn != turn })
}

func decode[T any](t *testing.T, e core.Event) (v T) {
	t.Helper()
	if err := json.Unmarshal(e.Data, &v); err != nil {
		t.Fatalf("event %d (%s): %v", e.Seq, e.Type, err)
	}
	return v
}

// said lists the messages in the events.
func said(t *testing.T, evs []core.Event) (out []string) {
	t.Helper()
	for _, e := range ofType(evs, acp.EventMessage) {
		out = append(out, decode[acp.Text](t, e).Text)
	}
	return out
}

// streamed joins the text that was flushed while the turn ran.
func streamed(t *testing.T, evs []core.Event) string {
	t.Helper()
	var b strings.Builder
	for _, e := range ofType(evs, "step.text") {
		b.WriteString(decode[acp.Text](t, e).Text)
	}
	return b.String()
}

// wantSaid checks the messages of a turn.
func wantSaid(t *testing.T, evs []core.Event, want ...string) {
	t.Helper()
	if got := said(t, evs); !slices.Equal(got, want) {
		t.Errorf("the agent said %q, want %q", got, want)
	}
}

// wantRecall checks what the agent knows, by its answer to "recall".
func wantRecall(t *testing.T, evs []core.Event, want ...string) {
	t.Helper()
	got := said(t, evs)
	for _, w := range want {
		if len(got) == 0 || !strings.Contains(got[0], w) {
			t.Errorf("the agent said %q, want %q in it", got, w)
		}
	}
}

// wantSession checks how the agent got its memory.
func wantSession(t *testing.T, evs []core.Event, path string) acp.SessionInfo {
	t.Helper()
	all := ofType(evs, acp.EventSession)
	if len(all) != 1 {
		t.Fatalf("the turn has %d %s events, want 1", len(all), acp.EventSession)
	}
	info := decode[acp.SessionInfo](t, all[0])
	if info.Path != path {
		t.Fatalf("the session is %+v, want path %q", info, path)
	}
	return info
}

func TestACPTurns(t *testing.T) {
	e := newEnv(t, envOptions{})
	h := e.acpHost(acpOptions{})
	ctx := testContext(t)

	t.Run("reports and streamed text", func(t *testing.T) {
		th := e.acpThread(ctx)
		th.t = t
		evs := th.must("think hmm", "tool build", "stream 4 400 part")
		wantSession(t, evs, acp.PathNew)
		wantSaid(t, evs, "part1 part2 part3 part4 ")
		pieces := ofType(evs, "step.text")
		if got := streamed(t, evs); got != "hmmpart1 part2 part3 part4 " && got != "part1 part2 part3 part4 " {
			t.Errorf("streamed text is %q", got)
		}
		message := ofType(evs, acp.EventMessage)[0]
		if len(pieces) < 2 || pieces[0].Time.After(message.Time.Add(-500*time.Millisecond)) {
			t.Errorf("%d pieces of text, none long before the message was complete", len(pieces))
		}
		calls := ofType(evs, acp.EventToolCall)
		if len(calls) != 1 {
			t.Fatalf("%d tool calls, want 1", len(calls))
		}
		// The agent's output ends in a NUL character, which Postgres can't store.
		c := decode[acp.ToolCall](t, calls[0])
		if c.Title != "build" || c.Status != "completed" || string(c.Output) != "\"did build \uFFFD\"" {
			t.Errorf("the tool call is %+v with output %s", c, c.Output)
		}
		_, data, _ := turnEnd(evs, evs[0].Turn)
		if r := (acp.Result{}); json.Unmarshal(data["result"], &r) != nil || r.StopReason != "end_turn" || r.Text != "part1 part2 part3 part4 " {
			t.Errorf("the result is %s", data["result"])
		}
		// The next turn has the same process and session.
		evs = th.must("recall")
		if len(ofType(evs, acp.EventSession)) != 0 {
			t.Error("the second turn opened a session again")
		}
		wantRecall(t, evs, "prompts 2", "seeded false")
	})

	t.Run("permission", func(t *testing.T) {
		for _, option := range []string{"yes", "no"} {
			th := e.acpThread(ctx)
			th.t = t
			turn := th.submit("ask rm")
			key := th.question(turn)
			own := ofTurn(must(readLog(ctx, th.c, th.id))(t), turn)
			q := decode[struct {
				Question struct{ Data acp.Permission }
			}](t, ofType(own, "question")[0]).Question.Data
			if q.ToolCall.Title != "rm" || len(q.Options) != 2 || len(ofType(own, acp.EventToolCall)) != 1 {
				t.Errorf("the question is %+v, after %d tool calls", q, len(ofType(own, acp.EventToolCall)))
			}
			if !must(th.c.Answer(ctx, th.id, turn, key, acp.PermissionAnswer{Option: option}))(t).Accepted {
				t.Error("the answer was not accepted")
			}
			evs, _ := th.end(turn, "done")
			wantSaid(t, evs, "permission: "+option)
		}
	})

	t.Run("cancelled while working", func(t *testing.T) {
		th := e.acpThread(ctx)
		th.t = t
		before := len(h.sent("cancel"))
		turn := th.submit("tool one", "hang")
		// Both are stored while the agent still works.
		th.until(turn, "a tool call and text", func(own []core.Event) bool {
			return len(ofType(own, acp.EventToolCall)) == 1 && streamed(t, own) == "hanging"
		})
		if err := th.c.CancelTurn(ctx, turn); err != nil {
			t.Fatal(err)
		}
		th.end(turn, "cancelled")
		if n := len(h.sent("cancel")) - before; n != 1 {
			t.Errorf("the agent got session/cancel %d times, want once", n)
		}
		evs := th.must("recall")
		wantRecall(t, evs, "prompts 2")
		if len(ofType(evs, acp.EventSession)) != 0 {
			t.Error("the agent was started again")
		}
	})

	t.Run("cancelled while asking", func(t *testing.T) {
		th := e.acpThread(ctx)
		th.t = t
		before := len(h.sent("cancel"))
		turn := th.submit("ask deploy to mars")
		th.question(turn)
		if err := th.c.CancelTurn(ctx, turn); err != nil {
			t.Fatal(err)
		}
		th.end(turn, "cancelled")
		if n := len(h.sent("cancel")) - before; n != 1 {
			t.Errorf("the agent got session/cancel %d times, want once", n)
		}
		if !slices.Contains(h.sent("permission cancelled"), "deploy to mars") {
			t.Error("the agent's request was not answered as cancelled")
		}
		wantRecall(t, th.must("recall"), "prompts 2")
	})

	t.Run("a child's result", func(t *testing.T) {
		// An ACP agent can't spawn threads, so the parent is another runtime. It
		// can't park either, so the result comes back as a turn of its own.
		child := make(chan core.ThreadID, 1)
		results := make(chan core.Message, 1)
		e.local(0, "boss", nil, 1, boss{func(ctx context.Context, t runtime.Turn) error {
			if in := t.Input()[0]; in.Role == "child" {
				results <- in
				return nil
			}
			id, err := t.Spawn(ctx, "agent", runtime.Child{Runtime: "acp", Input: "say from the child"})
			if err == nil {
				child <- id
			}
			return err
		}})
		newThread(ctx, t, e.client(0), "boss", "go")
		id := recv(ctx, t, "the child", child)
		in := recv(ctx, t, "the child's result", results)
		var got struct {
			Thread core.ThreadID `json:"thread_id"`
			Status string
			Result acp.Result
		}
		if err := json.Unmarshal([]byte(in.Text), &got); err != nil {
			t.Fatalf("the result %s: %v", in.Text, err)
		}
		if got.Thread != id || got.Status != "done" || got.Result.Text != "from the child" {
			t.Errorf("the parent got %+v", got)
		}

		// The same message to an ACP thread becomes a prompt it can read.
		th := e.acpThread(ctx)
		th.t = t
		turn := must(th.c.Submit(ctx, th.id, client.Input{Messages: []core.Message{in}}))(t).Turn
		th.end(turn, "done")
		want := fmt.Sprintf("The child thread %s of this conversation has finished. Its status is \"done\".", id)
		prompts := h.sent("prompt")
		if last := prompts[len(prompts)-1]; !strings.Contains(last, want) || !strings.Contains(last, "from the child") {
			t.Errorf("the prompt is %q", last)
		}
	})

	t.Run("deleted", func(t *testing.T) {
		// The runner still holds the thread, and its agent runs in the directory.
		th := e.acpThread(ctx)
		th.t = t
		th.must("write notes.txt hi")
		dir := filepath.Join(h.root, string(th.id))
		if _, err := os.Stat(filepath.Join(dir, "notes.txt")); err != nil {
			t.Fatal(err)
		}
		if err := th.c.Delete(ctx, th.id); err != nil {
			t.Fatal(err)
		}
		waitRemoved(ctx, t, dir)
	})
}

// boss is a runtime that can't park.
type boss struct {
	run func(ctx context.Context, t runtime.Turn) error
}

func (boss) Name() string                       { return "boss" }
func (boss) Capabilities() runtime.Capabilities { return runtime.Capabilities{} }
func (b boss) Open(context.Context, runtime.Thread) (runtime.Session, error) {
	return b, nil
}
func (b boss) RunTurn(ctx context.Context, t runtime.Turn) error { return b.run(ctx, t) }
func (boss) Close() error                                        { return nil }

func waitRemoved(ctx context.Context, t *testing.T, path string) {
	t.Helper()
	for {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s is still there", path)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestACPQuestionHoldLimit(t *testing.T) {
	e := newEnv(t, envOptions{env: []string{"BOTCORE_ASK_HOLD_LIMIT=1s"}})
	h := e.acpHost(acpOptions{})
	th := e.acpThread(testContext(t))
	turn := th.submit("ask deploy")
	evs, reason := th.end(turn, "failed")
	if !strings.Contains(reason, "its question got no answer") {
		t.Errorf("the turn failed with %q", reason)
	}
	if got := h.sent("permission cancelled"); !slices.Equal(got, []string{"deploy"}) {
		t.Errorf("cancelled requests are %q, want the one", got)
	}
	if s := ofType(evs, acp.EventStop); len(s) != 1 || decode[acp.Stop](t, s[0]).Reason != "cancelled" {
		t.Errorf("the agent's stops are %v", s)
	}
	wantRecall(t, th.must("recall"), "prompts 2")
}

// The runner and its agent are killed in the middle of a turn. That turn fails
// and its prompt is not sent again. The next one works, whether the agent's
// files are still there or not.
func TestFailureACPRunnerKilledMidTurn(t *testing.T) {
	for _, c := range []struct {
		name, agent string
		lost        bool // the machine is gone with its files
		path        string
	}{
		{"resume", "-resume -load", false, acp.PathResume},
		{"load", "-load", false, acp.PathLoad},
		{"seeded", "-resume -load", true, acp.PathSeeded},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, envOptions{})
			one := e.acpHost(acpOptions{agent: c.agent})
			th := e.acpThread(testContext(t))
			th.must("remember blue", "write notes.txt hi", "say noted")
			lost := th.submit("remember red", "say half of it", "tool build", "hang")
			th.until(lost, "the agent's work", func(own []core.Event) bool {
				return len(ofType(own, acp.EventToolCall)) == 1 && strings.HasSuffix(streamed(t, own), "hanging")
			})
			before := must(readLog(th.ctx, th.c, th.id))(t)
			one.crash()

			o := acpOptions{agent: c.agent, root: one.root}
			if c.lost {
				if err := os.RemoveAll(one.root); err != nil {
					t.Fatal(err)
				}
				o.root = ""
			}
			two := e.acpHost(o)
			own, reason := th.end(lost, "failed")
			if countStarts(own, lost) != 1 || !strings.Contains(reason, "runner") {
				t.Errorf("the lost turn started %d times and failed with %q", countStarts(own, lost), reason)
			}
			next := th.submit("recall", "cat notes.txt")
			evs, _ := th.end(next, "done")
			info := wantSession(t, evs, c.path)
			wantRecall(t, evs, "facts [blue; red]", fmt.Sprintf("seeded %t", c.lost))
			notes := map[bool]string{false: "notes.txt: hi", true: "notes.txt is missing"}[c.lost]
			if got := said(t, evs); len(got) != 2 || got[1] != notes {
				t.Errorf("the agent said %q, want %q and nothing else after the first", got, notes)
			}

			// Each prompt was sent once, and the lost one not on the new runner.
			if got := one.sent("prompt"); len(got) != 2 || !strings.HasPrefix(got[1], "remember red") {
				t.Errorf("the first runner sent %q", got)
			}
			if got := two.sent("prompt"); !slices.Equal(got, []string{"recall\ncat notes.txt"}) {
				t.Errorf("the second runner sent %q", got)
			}

			// What was stored before the crash is still there once, and the only
			// addition apart from the next turn is the end of the lost one.
			all := must(readLog(th.ctx, th.c, th.id))(t)
			var added []string
			for _, ev := range all[len(before):] {
				if ev.Turn != next {
					added = append(added, ev.Type)
				}
			}
			if !slices.Equal(added, []string{"turn.ended"}) {
				t.Errorf("events added to the earlier turns: %q", added)
			}
			if !c.lost {
				if info.TranscriptBytes != 0 {
					t.Errorf("an agent that kept its session got a transcript: %+v", info)
				}
				return
			}
			got := transcriptOf(t, two, th.id, e.storedRefs(th.ctx, th.id)[acp.RefSession].Value)
			for _, want := range []string{"remember blue", "noted", "remember red", "half of it", "hanging", "[Tool] build (completed)", "was not finished"} {
				if !strings.Contains(got, want) {
					t.Errorf("the transcript lacks %q:\n%s", want, got)
				}
			}
			if len(info.Tried) != 2 {
				t.Errorf("the ways tried before are %q, want 2", info.Tried)
			}
		})
	}
}

// transcriptOf returns the first block of the first prompt of a session, from
// the file the test agent keeps of it.
func transcriptOf(t *testing.T, h *acpHost, th core.ThreadID, session string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(h.root, string(th), ".testagent", session+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var prompts [][]string
	if err := json.Unmarshal(raw, &prompts); err != nil {
		t.Fatal(err)
	}
	if len(prompts) == 0 || len(prompts[0]) != 2 {
		t.Fatalf("the session's prompts are %q, want a transcript in the first", prompts)
	}
	return prompts[0][0]
}

// A thread moves between machines with its files, through a workspace that
// copies them to shared storage when the thread is paused.
func TestFailureACPWorkspaceMoves(t *testing.T) {
	e := newEnv(t, envOptions{})
	shared := t.TempDir()
	host := func(idle time.Duration) *acpHost {
		return e.acpHost(acpOptions{agent: "-load", shared: shared, idle: idle})
	}
	th := e.acpThread(testContext(t))
	copied := func() int {
		names, err := filepath.Glob(filepath.Join(shared, string(th.id), "copy-*"))
		if err != nil {
			t.Fatal(err)
		}
		return len(names)
	}

	// An idle thread is copied while its runner stays up.
	one := host(100 * time.Millisecond)
	th.must("remember blue", "write notes.txt hi")
	for copied() == 0 {
		if th.ctx.Err() != nil {
			t.Fatal("the idle thread was not copied")
		}
		time.Sleep(20 * time.Millisecond)
	}
	one.shutDown() // lets it finish storing the ref
	if n := copied(); n != 1 {
		t.Errorf("there are %d copies, want 1", n)
	}

	// The next runner has the files. The copy is as new as the log, so there is
	// nothing that the agent must be told.
	two := host(0)
	evs := th.must("recall", "cat notes.txt")
	if info := wantSession(t, evs, acp.PathLoad); info.TranscriptBytes != 0 {
		t.Errorf("the agent was told again what it knows: %+v", info)
	}
	wantRecall(t, evs, "facts [blue]")
	if got := said(t, evs); len(got) != 2 || got[1] != "notes.txt: hi" {
		t.Errorf("the agent said %q", got)
	}

	// Shutting down copies too, after stopping the turn that runs. The turn
	// itself is failed when the next runner takes the thread.
	turn := th.submit("remember red", "tool one", "hang")
	th.until(turn, "a tool call", func(own []core.Event) bool { return len(ofType(own, acp.EventToolCall)) > 0 })
	two.shutDown()
	if n := copied(); n != 2 {
		t.Errorf("there are %d copies, want 2", n)
	}
	three := host(0)
	th.end(turn, "failed")
	evs = th.must("recall", "remember green")
	// It is told how the turn ended, but not again what was asked in it.
	wantSession(t, evs, acp.PathLoad)
	wantRecall(t, evs, "facts [blue; red; green]")

	// A crash copies nothing. The next agent has the files from before and is
	// told what came after them, and only that.
	turn = th.submit("remember pink", "tool two", "hang")
	th.until(turn, "a tool call", func(own []core.Event) bool { return len(ofType(own, acp.EventToolCall)) > 0 })
	three.crash()
	four := host(0)
	th.end(turn, "failed")
	evs = th.must("recall")
	if info := wantSession(t, evs, acp.PathLoad); info.TranscriptBytes == 0 {
		t.Errorf("the agent was not told what it missed: %+v", info)
	}
	wantRecall(t, evs, "facts [blue; red; green; pink]")

	if err := th.c.Delete(th.ctx, th.id); err != nil {
		t.Fatal(err)
	}
	waitRemoved(th.ctx, t, filepath.Join(shared, string(th.id)))
	waitRemoved(th.ctx, t, filepath.Join(four.root, string(th.id)))
}
