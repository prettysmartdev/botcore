package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// The tests call no model and need no login. Claude Code and Codex are the test
// agent of sdk/acp, and aw is this test program itself, started as standInAw.
// They show that the runner offers the agents, passes a reply on, and asks before
// a command runs. How the real agents behave is for a person with logins to see.

func TestMain(m *testing.M) {
	if os.Getenv("LOCAL_EXAMPLE_STAND_IN") == "aw" {
		standInAw()
		return
	}
	os.Exit(m.Run())
}

// ready returns the agents that the runner offers, by name, with stand-ins for
// the programs. The runner's own variables for botcore are set, as they are for
// "go run . runner".
func ready(t *testing.T) map[string]runtime.Runtime {
	t.Helper()
	source, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	agent := filepath.Join(dir, "testagent")
	build := exec.Command("go", "build", "-o", agent, "github.com/prettysmartdev/botcore/sdk/acp/testagent")
	build.Dir = source
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("the test agent doesn't build: %v\n%s", err, out)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir) // work/ is made where the runner starts
	t.Setenv("CLAUDE_COMMAND", agent)
	t.Setenv("CODEX_COMMAND", agent)
	t.Setenv("AW_COMMAND", self)
	t.Setenv("LOCAL_EXAMPLE_STAND_IN", "aw")
	t.Setenv("AW_ANTHROPIC_API_KEY", "not-a-key")
	t.Setenv("BOTCORE_URL", "http://botcore.invalid")
	t.Setenv("BOTCORE_TOKEN", "the-runners-token")

	var said bytes.Buffer
	offered, err := offers(&said)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]runtime.Runtime{}
	for _, rt := range offered {
		byName[rt.Name()] = rt
	}
	if len(byName) != 3 || strings.Contains(said.String(), " off ") {
		t.Fatalf("not every agent is offered:\n%s", said.String())
	}
	return byName
}

// said is the text of a turn's steps.
func said(th *runtimetest.Thread, turn core.TurnID) string {
	text := ""
	for _, e := range th.Events() {
		if e.Turn == turn && e.Type == "step.text" {
			var d struct{ Text string }
			_ = json.Unmarshal(e.Data, &d)
			text += d.Text
		}
	}
	return text
}

// done waits for the turn and fails the test unless it ended well.
func done(t *testing.T, th *runtimetest.Thread, turn core.TurnID) {
	t.Helper()
	if end := th.Wait(turn); end.Status != runtimetest.Done {
		t.Fatalf("the turn %s: %s", end.Status, end.Error)
	}
}

// choose answers the turn's question with its option of the kind, and returns
// what the question asked about.
func choose(t *testing.T, th *runtimetest.Thread, turn core.TurnID, kind string) acp.Permission {
	t.Helper()
	q := th.Question(turn)
	var ask acp.Permission
	if err := json.Unmarshal(q.Data, &ask); err != nil {
		t.Fatalf("the question %s: %v", q.Data, err)
	}
	for _, o := range ask.Options {
		if o.Kind == kind || o.ID == kind {
			th.Answer(turn, q.Key, acp.PermissionAnswer{Option: o.ID})
			return ask
		}
	}
	t.Fatalf("the question has no option %q: %s", kind, q.Data)
	return ask
}

func TestAdapters(t *testing.T) {
	agents := ready(t)
	for _, name := range []string{"claude", "codex"} {
		t.Run(name, func(t *testing.T) {
			th := runtimetest.Start(t, agents[name], runtimetest.Config{})

			turn := th.Submit("say hello from the agent")
			done(t, th, turn)
			if got := th.WaitEvent(turn, acp.EventMessage); !strings.Contains(string(got.Data), "hello from the agent") {
				t.Errorf("the reply is %s", got.Data)
			}

			turn = th.Submit("ask run ls")
			if ask := choose(t, th, turn, "allow_once"); ask.ToolCall.Title != "run ls" {
				t.Errorf("the question is about %q, want the command", ask.ToolCall.Title)
			}
			done(t, th, turn)
			if got := th.WaitEvent(turn, acp.EventMessage); !strings.Contains(string(got.Data), "permission: yes") {
				t.Errorf("after the answer yes, the agent said %s", got.Data)
			}

			turn = th.Submit("ask run ls")
			choose(t, th, turn, "reject_once")
			done(t, th, turn)
			if got := th.WaitEvent(turn, acp.EventMessage); !strings.Contains(string(got.Data), "permission: no") {
				t.Errorf("after the answer no, the agent said %s", got.Data)
			}
		})
	}
}

func TestAw(t *testing.T) {
	th := runtimetest.Start(t, ready(t)["aw"], runtimetest.Config{})

	turn := th.Submit("hello")
	done(t, th, turn)
	if got, want := said(th, turn), "Hello from aw."; got != want {
		t.Errorf("the reply is %q, want %q", got, want)
	}

	// The second turn goes on with aw's session, and the command waits for its answer.
	turn = th.Submit("run ls")
	if ask := choose(t, th, turn, "allow"); ask.ToolCall.Title != "shell: ls" || len(ask.Options) != 2 {
		t.Errorf("the question is %+v", ask)
	}
	done(t, th, turn)
	if got, want := said(th, turn), "Resumed. Ran ls."; got != want {
		t.Errorf("after the answer allow, aw said %q, want %q", got, want)
	}
	calls := 0
	for _, e := range th.Events() {
		if e.Turn == turn && e.Type == acp.EventToolCall {
			calls++
		}
	}
	if calls == 0 {
		t.Error("the tool call has no event")
	}

	turn = th.Submit("run ls")
	choose(t, th, turn, "deny")
	done(t, th, turn)
	if got, want := said(th, turn), "Resumed. Did not run ls."; got != want {
		t.Errorf("after the answer deny, aw said %q, want %q", got, want)
	}

	turn = th.Submit("fail")
	if end := th.Wait(turn); end.Status != "failed" || !strings.Contains(end.Error, "no credit") {
		t.Errorf("the turn that aw failed %s: %s", end.Status, end.Error)
	}
}

// standInAw does what the runner needs of aw: "--version", and "run -s" with
// Open Responses on stdin and stdout. Its input says what it does.
func standInAw() {
	if slices.Contains(os.Args, "--version") {
		fmt.Println("aw 0.3.0")
		return
	}
	in, out := bufio.NewScanner(os.Stdin), json.NewEncoder(os.Stdout)
	read := func() map[string]string {
		line := map[string]string{}
		if in.Scan() {
			_ = json.Unmarshal(in.Bytes(), &line)
		}
		return line
	}
	say := func(event string, more map[string]any) {
		line := map[string]any{"type": event}
		for k, v := range more {
			line[k] = v
		}
		_ = out.Encode(line)
	}
	text := func(s string) { say("response.output_text.delta", map[string]any{"delta": s}) }
	fail := func(why string) {
		say("response.failed", map[string]any{"response": map[string]any{"error": map[string]string{"code": "server_error", "message": why}}})
	}

	request := read()
	say("response.created", nil)
	// An agent must not have the runner's token.
	if i := slices.IndexFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "BOTCORE_") }); i >= 0 {
		fail("aw was given " + os.Environ()[i])
		return
	}
	if slices.Contains(os.Args, "--resume") {
		text("Resumed. ")
	}
	switch request["input"] {
	case "run ls":
		say("response.output_item.added", map[string]any{"item": map[string]string{"type": "aw:tool_call", "call_id": "call_1", "name": "shell", "arguments": `{"command":"ls"}`, "status": "in_progress"}})
		say("aw:approval_request", map[string]any{"id": "approval_1", "text": "shell: ls",
			"choices": []map[string]string{{"key": "allow", "label": "Allow"}, {"key": "deny", "label": "Deny"}}})
		switch answer := read(); {
		case answer["type"] != "aw:approval_response" || answer["id"] != "approval_1":
			fail(fmt.Sprint("no answer to the question: ", answer))
			return
		case answer["choice"] == "allow":
			text("Ran ls.")
		default:
			text("Did not run ls.")
		}
	case "fail":
		fail("no credit")
		return
	default:
		text("Hello ")
		text("from aw.")
	}
	say("response.completed", nil)
}
