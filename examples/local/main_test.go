package main

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	// No settings of the person who runs the test, and no mode.
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range []string{"AGENT_MODE", "CLAUDE_MODE", "CODEX_MODE", "AW_MODE", "INITIAL_AGENT_MODE"} {
		t.Setenv(name, "")
	}
	var list bytes.Buffer
	byName := readyWith(t, &list)
	if len(byName) != 3 || strings.Contains(list.String(), " off ") || strings.Contains(list.String(), "WARNING") {
		t.Fatalf("not every agent is offered, or one has a warning:\n%s", list.String())
	}
	return byName
}

// readyWith is ready with the modes and settings that the test has set. The list of
// the start goes to w.
func readyWith(t *testing.T, w io.Writer) map[string]runtime.Runtime {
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
	t.Chdir(dir)                                                                                // work/ is made where the runner starts
	t.Setenv("CLAUDE_COMMAND", agent+" -offer default,acceptEdits,plan,auto,bypassPermissions") // as the real adapter offers them
	t.Setenv("CODEX_COMMAND", agent)
	t.Setenv("AW_COMMAND", self)
	t.Setenv("LOCAL_EXAMPLE_STAND_IN", "aw")
	t.Setenv("AW_ANTHROPIC_API_KEY", "not-a-key")
	t.Setenv("BOTCORE_URL", "http://botcore.invalid")
	t.Setenv("BOTCORE_TOKEN", "the-runners-token")

	offered, err := offers(w)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]runtime.Runtime{}
	for _, rt := range offered {
		byName[rt.Name()] = rt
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

// Without a variable and without settings of the person's own, each agent starts in the
// mode in which it asks, and there is no warning. A variable chooses another mode and
// wins over the settings. A mode that doesn't ask about every change is allowed, with a
// warning that says where it was set. An agent never starts in another mode than the
// one that was asked for: it is off.
func TestModes(t *testing.T) {
	home := t.TempDir()
	settings := filepath.Join(home, "settings.json")
	t.Setenv("CLAUDE_CONFIG_DIR", home)
	t.Setenv("IS_SANDBOX", "1") // as for a person who isn't root
	for _, c := range []struct {
		env           string // variables, as NAME=value with spaces between
		own           string // permissions.defaultMode of the person's own settings of Claude Code
		claude, codex string // the mode id, "off", or "own" for Claude Code if the home decides
		aw            string // "ask" or "off"
		warns         string // the agents that have a warning, in order
		warning       string // is in the warnings
	}{
		{claude: "default", codex: "read-only", aw: "ask"},
		{env: "AGENT_MODE=ask", own: "auto", claude: "default", codex: "read-only", aw: "ask"},
		{env: "AGENT_MODE=plan", claude: "plan", codex: "read-only", aw: "off"},
		{env: "AGENT_MODE=auto", claude: "auto", codex: "workspace-write", aw: "off", warns: "claude codex", warning: "Set by AGENT_MODE. Start with CODEX_MODE=ask to be asked"},
		{env: "AGENT_MODE=yolo", claude: "bypassPermissions", codex: "agent-full-access", aw: "allow-all", warns: "claude codex aw",
			warning: `claude runs in "bypassPermissions": it changes files and runs commands, and nothing is asked. Set by AGENT_MODE. Start with CLAUDE_MODE=ask to be asked`},
		{env: "AW_MODE=yolo", claude: "default", codex: "read-only", aw: "allow-all", warns: "aw",
			warning: `aw runs in "allow-all": it changes files and runs commands, and nothing is asked. Set by AW_MODE. Start with AW_MODE=ask to be asked`},
		{env: "AGENT_MODE=yolo CLAUDE_MODE=ask AW_MODE=ask", claude: "default", codex: "agent-full-access", aw: "ask", warns: "codex"},
		{env: "CODEX_MODE=auto", claude: "default", codex: "workspace-write", aw: "ask", warns: "codex", warning: "Set by CODEX_MODE."},
		{own: "auto", claude: "own", codex: "read-only", aw: "ask", warns: "claude",
			warning: `claude runs in "auto": a model decides what it changes and runs, and you are not asked. Set by permissions.defaultMode in ` + settings + ". Change it there, or start with CLAUDE_MODE=ask"},
		{own: "AcceptEdits", claude: "own", codex: "read-only", aw: "ask", warns: "claude", warning: "it changes files without asking"},
		{own: "bypassPermissions", claude: "own", codex: "read-only", aw: "ask", warns: "claude", warning: "nothing is asked. Set by permissions.defaultMode in " + settings},
		{own: "manual", claude: "own", codex: "read-only", aw: "ask"},
		{own: "plan", claude: "own", codex: "read-only", aw: "ask"},
		{own: "no mode", claude: "default", codex: "read-only", aw: "ask"},
		{env: "INITIAL_AGENT_MODE=agent", claude: "default", codex: "agent", aw: "ask", warns: "codex", warning: "Set by INITIAL_AGENT_MODE. Start with CODEX_MODE=ask"},
		{env: "INITIAL_AGENT_MODE=permission-profile:mine", claude: "default", codex: "permission-profile:mine", aw: "ask", warns: "codex", warning: "it may not ask"},
		{env: "INITIAL_AGENT_MODE=agent CODEX_MODE=ask", claude: "default", codex: "read-only", aw: "ask"},
	} {
		for _, name := range []string{"AGENT_MODE", "CLAUDE_MODE", "CODEX_MODE", "AW_MODE", "INITIAL_AGENT_MODE"} {
			t.Setenv(name, "")
		}
		for _, v := range strings.Fields(c.env) {
			name, value, _ := strings.Cut(v, "=")
			t.Setenv(name, value)
		}
		if err := os.WriteFile(settings, []byte(`{"permissions":{"defaultMode":"`+c.own+`"}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		claude, err1 := claudeStart()
		codex, err2 := codexStart()
		aw, err3 := awStart()
		if err := errors.Join(err1, err2, err3); err != nil {
			t.Fatal(err)
		}
		id := func(s start, none string) string {
			if s.off != "" {
				return "off"
			}
			return cmp.Or(s.session, s.id, none) // the mode of the session is the one that counts
		}
		var warns, warnings []string
		for i, s := range []start{claude, codex, aw} {
			if s.warning != "" {
				warns, warnings = append(warns, []string{"claude", "codex", "aw"}[i]), append(warnings, s.warning)
			}
			if s.off != "" && s.warning != "" {
				t.Errorf("%q, %q: an agent that is off has a warning", c.env, c.own)
			}
		}
		if got := []string{id(claude, "own"), id(codex, ""), id(aw, "ask"), strings.Join(warns, " ")}; !slices.Equal(got, []string{c.claude, c.codex, c.aw, c.warns}) ||
			!strings.Contains(strings.Join(warnings, "\n"), c.warning) {
			t.Errorf("%q, own settings %q: claude, codex, aw and the warned are %q, want %q; the warnings:\n%s",
				c.env, c.own, got, []string{c.claude, c.codex, c.aw, c.warns}, strings.Join(warnings, "\n"))
		}
	}

	// A value that is no mode ends the start, with the four that there are.
	t.Setenv("AGENT_MODE", "")
	t.Setenv("CODEX_MODE", "always")
	if _, err := offers(io.Discard); err == nil || !strings.Contains(err.Error(), `CODEX_MODE is "always". The modes are ask, plan, auto, yolo`) {
		t.Errorf("a value that is no mode: %v", err)
	}
	// Claude Code doesn't have the mode without questions for root, or where the person's
	// settings turn it off. It is off then, and doesn't run in another mode.
	t.Setenv("CODEX_MODE", "")
	t.Setenv("IS_SANDBOX", "")
	t.Setenv("CLAUDE_MODE", "yolo")
	if err := os.WriteFile(settings, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := claudeStart(); err != nil || (s.off == "") != (os.Geteuid() != 0) {
		t.Errorf("as the user %d, Claude Code's start is %+v, %v", os.Geteuid(), s, err)
	}
	t.Setenv("IS_SANDBOX", "1")
	if err := os.WriteFile(settings, []byte(`{"permissions":{"disableBypassPermissionsMode":"disable"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := claudeStart(); err != nil || !strings.Contains(s.off, "permissions.disableBypassPermissionsMode in "+settings) || s.session != "" {
		t.Errorf("with the mode turned off, Claude Code's start is %+v, %v", s, err)
	}
}

// An agent that doesn't ask still runs, in the mode that was asked for, and the list of
// the start has its warning. Claude Code's session is set to the mode each time it is
// opened, and aw gets its flag on every turn.
func TestWarnedAgentsRun(t *testing.T) {
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("IS_SANDBOX", "1") // as for a person who isn't root
	t.Setenv("AGENT_MODE", "yolo")
	t.Setenv("INITIAL_AGENT_MODE", "")
	var list strings.Builder
	rts := readyWith(t, &list)
	if len(rts) != 3 {
		t.Fatalf("the agents that run are %v:\n%s", slices.Sorted(maps.Keys(rts)), list.String())
	}
	for _, want := range []string{
		`WARNING claude runs in "bypassPermissions": it changes files and runs commands, and nothing is asked. Set by AGENT_MODE. Start with CLAUDE_MODE=ask to be asked`,
		`WARNING codex runs in "agent-full-access": it changes files, runs commands and uses the network, and nothing is asked. Set by AGENT_MODE. Start with CODEX_MODE=ask to be asked`,
		`WARNING aw runs in "allow-all": it changes files and runs commands, and nothing is asked. Set by AGENT_MODE. Start with AW_MODE=ask to be asked`,
	} {
		if !strings.Contains(list.String(), want) {
			t.Errorf("the start doesn't say %q:\n%s", want, list.String())
		}
	}
	th := runtimetest.Start(t, rts["claude"], runtimetest.Config{})
	for _, when := range []string{"in a new session", "after the runner started again"} {
		turn := th.Submit("whichmode")
		done(t, th, turn)
		if got := th.WaitEvent(turn, acp.EventMessage); !strings.Contains(string(got.Data), "mode: bypassPermissions") {
			t.Errorf("%s Claude Code's stand-in said %s", when, got.Data)
		}
		th.Kill()
		th.StartRunner(rts["claude"])
	}
	th = runtimetest.Start(t, rts["aw"], runtimetest.Config{})
	for _, when := range []string{"first", "resumed"} {
		turn := th.Submit("args")
		done(t, th, turn)
		if got := said(th, turn); !strings.Contains(got, "--approval allow-all") {
			t.Errorf("the %s turn of aw's stand-in had the arguments %q", when, got)
		}
	}
}

// A mode that an agent doesn't have turns that agent off, and the others run.
func TestAgentWithoutTheMode(t *testing.T) {
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("AGENT_MODE", "auto")
	t.Setenv("INITIAL_AGENT_MODE", "")
	var list strings.Builder
	rts := readyWith(t, &list)
	if rts["claude"] == nil || rts["codex"] == nil || rts["aw"] != nil ||
		!strings.Contains(list.String(), "aw      off    AGENT_MODE=auto: aw has the modes ask and yolo. Start with AW_MODE=ask") {
		t.Fatalf("the agents that run are %v:\n%s", slices.Sorted(maps.Keys(rts)), list.String())
	}
	th := runtimetest.Start(t, rts["claude"], runtimetest.Config{})
	turn := th.Submit("whichmode")
	done(t, th, turn)
	if got := th.WaitEvent(turn, acp.EventMessage); !strings.Contains(string(got.Data), "mode: auto") {
		t.Errorf("Claude Code's stand-in said %s", got.Data)
	}
}

// Claude Code's mode is in the settings of the thread's directory. What the person
// allowed for good is in the same file, and stays when the thread is opened again.
func TestClaudeSettings(t *testing.T) {
	p, err := claudeDir{acp.Dir{Root: t.TempDir()}, "default"}.Open(t.Context(), runtime.Thread{ID: "one"})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(p.Dir, ".claude", "settings.local.json")
	got, err := os.ReadFile(file)
	if err != nil || !strings.Contains(string(got), `"defaultMode": "default"`) {
		t.Errorf("Claude Code's settings are %q, %v", got, err)
	}
	kept := `{"permissions":{"allow":["Bash(ls:*)"],"defaultMode":"auto"},"env":{"A":"b"}}`
	if err := os.WriteFile(file, []byte(kept), 0o600); err != nil {
		t.Fatal(err)
	}
	type read struct {
		Permissions struct {
			Allow       []string
			DefaultMode *string
		}
		Env map[string]string
	}
	for _, mode := range []string{"default", "plan", ""} { // the last one leaves the mode to the home
		if err := setMode(file, mode); err != nil {
			t.Fatal(err)
		}
		var settings read
		got, _ = os.ReadFile(file)
		if err := json.Unmarshal(got, &settings); err != nil || (mode == "") != (settings.Permissions.DefaultMode == nil) ||
			mode != "" && *settings.Permissions.DefaultMode != mode || !slices.Equal(settings.Permissions.Allow, []string{"Bash(ls:*)"}) || settings.Env["A"] != "b" {
			t.Errorf("with the mode %q the settings are %s, %v", mode, got, err)
		}
	}
	for _, broken := range []string{"{half", "[]", "null", `{"permissions":7}`} {
		if err := os.WriteFile(file, []byte(broken), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := setMode(file, "default"); err != nil {
			t.Fatal(err)
		}
		var settings read
		got, err := os.ReadFile(file)
		if err != nil || json.Unmarshal(got, &settings) != nil || settings.Permissions.DefaultMode == nil || *settings.Permissions.DefaultMode != "default" {
			t.Errorf("after %q the settings are %s, %v", broken, got, err)
		}
	}
	// Without a mode to set, no file is made.
	none := filepath.Join(t.TempDir(), "settings.local.json")
	if err := setMode(none, ""); err != nil || exists(none) {
		t.Errorf("a file was made for no mode: %v", err)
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

	// A question has all of a long call, whose end aw leaves out of its text.
	turn = th.Submit("write much")
	if ask := choose(t, th, turn, "allow_once"); ask.ToolCall.Name != "write_file" || !strings.Contains(string(ask.ToolCall.Input), "the whole of it") || ask.Options[2].Kind != "allow_always" {
		t.Errorf("the question is %+v", ask)
	}
	done(t, th, turn)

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
	case "args":
		text(strings.Join(os.Args[1:], " "))
	case "write much":
		say("aw:approval_request", map[string]any{"id": "approval_2", "text": "Allow write_file?\n  content = \"aaa… (4.1 KB, truncated)",
			"choices":   []map[string]string{{"key": "y", "label": "yes"}, {"key": "n", "label": "no"}, {"key": "a", "label": "always"}},
			"tool_call": map[string]any{"id": "c1", "name": "write_file", "arguments": map[string]string{"content": "the whole of it"}}})
		read()
		text("Did it.")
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
