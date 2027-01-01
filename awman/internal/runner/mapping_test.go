package runner

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// remembers sets an agent that keeps its conversation under an id.
func (f *fixture) remembers(prompt, conversation string) {
	f.agent(prompt, func(_ context.Context, run *daemontest.Run) error {
		run.Conversation(conversation)
		return nil
	})
}

func TestDeclaresNothingItCannotKeep(t *testing.T) {
	r := New(config.Runtime{Name: "coder"}, nil, Options{})
	if r.Name() != "coder" || r.Version() == "" || r.Capabilities() != (runtime.Capabilities{}) {
		t.Errorf("name %q, version %q, capabilities %+v", r.Name(), r.Version(), r.Capabilities())
	}
}

func TestFirstTurn(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefBase: testBase, RefPromptPrefix: "Work with care."}})
	const prompt = "Work with care.\n\nfix the bug"
	f.agent(prompt, func(_ context.Context, run *daemontest.Run) error {
		run.Conversation("conversation-1")
		run.Activity(daemon.ActivityThinking, "a plan")
		run.Output("hello")
		run.Stderr("a path on the machine: /srv/awman")
		run.Activity(daemon.ActivityToolUse, "ls")
		run.Activity(daemon.ActivityToolResult, "3 files")
		run.Activity(daemon.ActivityMessage, "comes as text")
		run.Activity(daemon.ActivityToolUse, "make")
		run.Message("All done")
		run.Commit("c0ffee42")
		return nil
	})
	f.secrets = []string{"/srv/awman"}
	turn := f.must("fix the bug")

	s := f.wantSessions(1)[0]
	if s.Repo != testRepo || s.Branch != "botcore/thread-1" || s.Base != testBase || !s.Push || s.Status != "active" ||
		!maps.Equal(s.Labels, map[string]string{LabelThread: "thread-1"}) {
		t.Errorf("the session is %+v", s)
	}
	if n := len(f.d.Commands()); n != 1 {
		t.Fatalf("%d commands, want 1", n)
	}
	c := f.commandOf(prompt)
	if c.Session != s.ID || c.Agent != "claude" || c.Model != "model-1" || c.Profile != "t-thread-1" || c.Resume != "" ||
		c.Starts != 1 || !maps.Equal(c.Labels, map[string]string{LabelTurn: string(turn)}) {
		t.Errorf("the command is %+v", c)
	}

	f.wantTypes(turn, EventStart, EventThinking, EventToolCall, EventActivity, EventToolCall, EventMessage, EventStop)
	if got, want := find[Start](f, turn, EventStart), (Start{Agent: "claude", Conversation: Fresh, Stream: StreamText}); got != want {
		t.Errorf("start is %+v, want %+v", got, want)
	}
	if got, want := find[Activity](f, turn, EventActivity), (Activity{Kind: daemon.ActivityToolResult, Summary: "3 files"}); got != want {
		t.Errorf("the activity is %+v, want %+v", got, want)
	}
	if got := find[Text](f, turn, EventMessage).Text; got != "All done" {
		t.Errorf("the message is %q", got)
	}
	if got, want := find[Stop](f, turn, EventStop), (Stop{Recovered: Fresh, Pushed: true}); got != want {
		t.Errorf("stop is %+v, want %+v", got, want)
	}
	var calls []ToolCall
	first, last, text := -1, -1, -1
	for i, e := range f.Events() {
		switch e.Type {
		case EventToolCall:
			var c ToolCall
			if err := json.Unmarshal(e.Data, &c); err != nil || e.ID != c.ID {
				t.Errorf("a tool call: %v, %+v", err, e)
			}
			calls = append(calls, c)
		case EventStart:
			first = i
		case EventMessage:
			last = i
		case "step.text":
			text = i
			if first < 0 || last >= 0 {
				t.Error("text came before the start or after the message")
			}
		}
	}
	if text < 0 {
		t.Error("there is no text")
	}
	if want := []ToolCall{{"1", "ls", "in_progress"}, {"2", "make", "in_progress"}}; !slices.Equal(calls, want) {
		t.Errorf("the tool calls are %+v, want %+v", calls, want)
	}
	if got := f.text(turn); got != "hello\nAll done\n" {
		t.Errorf("the text is %q", got)
	}

	refs := f.Refs()
	if got, want := refs[RefConversation].Value, s.ID+" conversation-1"; got != want {
		t.Errorf("the ref of the conversation is %q, want %q", got, want)
	}
	if got := refs[RefCommit].Value; got != "c0ffee42" {
		t.Errorf("the ref of the commit is %q", got)
	}
}

// Without changes there is nothing to push, and so no commit to name.
func TestNothingPushed(t *testing.T) {
	f := start(t, setup{})
	turn := f.must("look around")
	if find[Stop](f, turn, EventStop).Pushed {
		t.Error("the turn says that it pushed")
	}
	if r, ok := f.Refs()[RefCommit]; ok {
		t.Errorf("there is a commit: %q", r.Value)
	}
	f.wantTypes(turn, EventStart, EventStop)
}

// The next turn goes on in the same clone and conversation, in the same runner
// and in one that knows only the refs.
func TestLaterTurnsResume(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefBase: testBase}})
	f.remembers("one", "conversation-1")
	f.wantConversation(f.must("one"), Fresh)

	f.wantConversation(f.must("two"), Resumed)
	if c := f.commandOf("two"); c.Resume != "conversation-1" {
		t.Errorf("the second turn resumes %q", c.Resume)
	}

	f.Stop()
	f.fresh()
	f.wantConversation(f.must("three"), Resumed)
	if c := f.commandOf("three"); c.Resume != "conversation-1" {
		t.Errorf("the turn on the new runner resumes %q", c.Resume)
	}
	if s := f.wantSessions(1)[0]; s.Status != "active" {
		t.Errorf("the session is %s", s.Status)
	}
}

// An agent can go on under a new id. Then that is the one to resume.
func TestConversationMoves(t *testing.T) {
	f := start(t, setup{})
	f.remembers("one", "conversation-1")
	f.remembers("two", "conversation-2")
	f.must("one")
	f.must("two")
	f.must("three")
	if c := f.commandOf("three"); c.Resume != "conversation-2" {
		t.Errorf("the third turn resumes %q", c.Resume)
	}
	if v := f.Refs()[RefConversation].Value; !strings.HasSuffix(v, " conversation-2") {
		t.Errorf("the ref is %q", v)
	}
}

func TestConversationOfAnotherSession(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefConversation: "ses_elsewhere conversation-9"}})
	f.wantConversation(f.must("one"), Fresh)
	if c := f.commandOf("one"); c.Resume != "" {
		t.Errorf("the command resumes %q", c.Resume)
	}
	if v := f.Refs()[RefConversation].Value; !strings.HasPrefix(v, f.wantSessions(1)[0].ID+" ") {
		t.Errorf("the ref is still %q", v)
	}
}

// Once the branch was pushed, a new clone goes on from it and not from the base.
func TestNewCloneAfterAPush(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefBase: testBase}})
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee42"); return nil })
	f.must("one")
	f.Stop()
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	f.fresh()
	f.wantConversation(f.must("two"), Fresh)
	if s := f.wantSessions(2)[1]; s.Base != "" || s.Branch != "botcore/thread-1" {
		t.Errorf("the new clone is of %q from %q", s.Branch, s.Base)
	}
}

func TestRefusedRefs(t *testing.T) {
	for name, tc := range map[string]struct {
		refs map[string]string
		want string
	}{
		"no repo":             {map[string]string{RefRepo: ""}, `no ref "repo"`},
		"a repo not allowed":  {map[string]string{RefRepo: "https://example.com/other/hidden.git"}, "may not work on the repository"},
		"a repo with a login": {map[string]string{RefRepo: "https://me:pass@example.com/acme/app.git"}, "may not work on the repository"},
		"a base like a flag":  {map[string]string{RefBase: "--upload-pack=evil"}, "starts with a dash"},
		"a base like a range": {map[string]string{RefBase: "main..hidden"}, `holds ".."`},
		"a base with a space": {map[string]string{RefBase: "main hidden"}, "a space"},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{refs: tc.refs, cfg: func(c *config.Runtime) { c.Repos = []string{"https://example.com/acme/*"} }})
			turn := f.fails("one", tc.want)
			f.wantSessions(0)
			f.wantTypes(turn)
		})
	}
}

func TestPromptSize(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefPromptPrefix: "house rules"}})
	room := daemon.MaxPrompt - len("house rules\n\n")
	turn := f.fails(strings.Repeat("x", room+1), "awman takes")
	if n := len(f.d.Commands()); n != 0 {
		t.Errorf("%d commands were submitted", n)
	}
	f.wantTypes(turn)
	fits := strings.Repeat("x", room)
	f.must(fits)
	f.wantStarts("house rules\n\n"+fits, 1)
}

func TestPromptLikeAnOption(t *testing.T) {
	f := start(t, setup{})
	for _, p := range []string{"--yolo", "-h", "--model=x and more", "- a list"} {
		f.must(p)
		// The empty line in front is how the client gets it past awman.
		if c := f.commandOf("\n" + p); c.Starts != 1 || c.Model != "model-1" {
			t.Errorf("%q ran as %+v", p, c)
		}
	}
}

func TestInputRoles(t *testing.T) {
	f := start(t, setup{refs: map[string]string{RefPromptPrefix: "house rules"}})
	f.end(f.SubmitMessages(
		core.Message{Role: "user", Text: "one"}, core.Message{Text: "two"},
		core.Message{Role: "child", Text: `{"status":"done"}`}, core.Message{Role: "reviewer", Text: "three"},
	), runtimetest.Done)
	f.wantStarts("house rules\n\none\n\ntwo\n\n"+
		"A child thread of this conversation has finished:\n{\"status\":\"done\"}\n\nMessage from reviewer:\nthree", 1)
}

func TestProfile(t *testing.T) {
	for id, want := range map[core.ThreadID]string{"thread-1": "t-thread-1", "AbC.9/x": "t-abc_9_x"} {
		if got := profile(id); got != want {
			t.Errorf("the profile of %q is %q, want %q", id, got, want)
		}
	}
}

// awman's own code is passed on, and nothing of its text.
func TestCleanErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&daemon.Error{HTTP: 409, Code: "session_not_ready", Message: "/secret"}, "awman refused (session_not_ready)"},
		{&daemon.Error{HTTP: 500, Code: "Not/a code", Message: "/secret"}, "awman refused (no code)"},
		{&daemon.Error{HTTP: 500, Message: "/secret"}, "awman refused (no code)"},
		{errors.New("dial unix /secret: refused"), "the awman daemon did not answer"},
		{daemon.ErrPromptTooLong, daemon.ErrPromptTooLong.Error()},
	} {
		if got := clean(tc.err).Error(); got != tc.want {
			t.Errorf("%v became %q, want %q", tc.err, got, tc.want)
		}
	}
	if clean(nil) != nil {
		t.Error("nil became an error")
	}
	if !errors.Is(clean(context.Canceled), context.Canceled) {
		t.Error("a cancel is no cancel any more")
	}
}

func TestLateEvents(t *testing.T) {
	f := start(t, setup{})
	f.d.LateEvents(true)
	f.agent("one", func(_ context.Context, run *daemontest.Run) error {
		for _, kind := range []string{daemon.ActivityThinking, daemon.ActivityToolUse, daemon.ActivityToolResult, daemon.ActivityThinking} {
			run.Activity(kind, "x")
			run.Output(kind)
		}
		run.Message("end")
		return nil
	})
	turn := f.must("one")
	f.wantTypes(turn, EventStart, EventThinking, EventToolCall, EventActivity, EventThinking, EventMessage, EventStop)
	if got, want := f.text(turn), "thinking\ntool_use\ntool_result\nthinking\nend\n"; got != want {
		t.Errorf("the text is %q, want %q", got, want)
	}
}

// awman has something of a command to follow only a moment after it took the command
// from its queue, and a stream that is opened before gets the events at the command's
// end. The runner opens the stream again until awman follows the command, so the
// agent's words come while it works, however long that moment is.
func TestEventsComeWhileTheAgentWorks(t *testing.T) {
	for _, slow := range []time.Duration{time.Millisecond, 30 * time.Millisecond, 300 * time.Millisecond} {
		t.Run(slow.String(), func(t *testing.T) {
			f := start(t, setup{})
			f.d.SlowStart(slow)
			release := make(chan struct{})
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
				run.Output("working")
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				run.Message("end")
				return nil
			})
			turn := f.Submit("one")
			f.until("the agent's first words while it works", func() bool { return strings.Contains(f.text(turn), "working") })
			close(release)
			f.end(turn, runtimetest.Done)
			if got, want := f.text(turn), "working\nend\n"; got != want {
				t.Errorf("the text is %q, want %q", got, want)
			}
		})
	}
}

// botcore tells the runtime how long its lease is. One that is too short for awman's
// lease to fit in would let a sandbox outlive the runner's hold on the thread, so
// nothing starts, and the operator is told what to set.
func TestShortLeaseIsRefused(t *testing.T) {
	f := start(t, setup{o: Options{Lease: lease.For}})
	f.fails("one", "a sandbox can only be stopped in time with 18s or more: raise BOTCORE_LEASE_TTL")
	f.wantSessions(0)
	if !strings.Contains(f.log.String(), "botcore's lease is too short for a sandbox") {
		t.Error("the runner's log doesn't say it")
	}
}
