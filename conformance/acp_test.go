package conformance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// machine is a place for ACP agents: a directory for the threads' files, and the
// file in which the test agent writes down what it was sent.
type machine struct{ root, trace string }

func newMachine(t *testing.T) machine {
	dir := t.TempDir()
	return machine{root: filepath.Join(dir, "threads"), trace: filepath.Join(dir, "trace")}
}

// coder is the ACP runtime with the test agent, whose commands are explained in
// sdk/acp/testagent.
func (w *world) coder(m machine, flags ...string) options {
	command := append([]string{w.d.programs.agent, "-trace", m.trace}, flags...)
	return options{runtimes: []runtimeSpec{{Kind: "acp", Name: "coder", Command: command, Root: m.root}, scripted}}
}

// sent returns the prompts, or the cancels and so on, that the agent got.
func (m machine) sent(what string) (out []string) {
	raw, _ := os.ReadFile(m.trace)
	for line := range strings.Lines(string(raw)) {
		if rest, ok := strings.CutPrefix(line, what+" "); ok {
			out = append(out, strings.TrimSpace(rest))
		}
	}
	return out
}

func lines(l ...string) string { return strings.Join(l, "\n") }

// said waits until the text that the running turn has streamed ends like this.
func (th *thread) said(turn, end string) {
	th.w.t.Helper()
	th.w.until("the agent to say "+end, func() bool {
		pieces := find(th.events(), turn, "step.text")
		if len(pieces) == 0 {
			return false
		}
		var last struct{ Text string }
		if err := json.Unmarshal(pieces[len(pieces)-1].GetData(), &last); err != nil {
			th.w.t.Fatal(err)
		}
		return strings.HasSuffix(last.Text, end)
	})
}

// What an ACP agent reports is stored as the same events, its turns share a
// session, and permission is a question to the user.
func TestConformanceACP(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		m := newMachine(t)
		w.start(s, "a", w.coder(m))
		th := w.thread("root", "coder")
		th.end(th.submit(lines("think hmm", "tool build <&>", "plan test it", "usage 12", "mode code", "commands", "say done é 🌍")), "done")
		for _, option := range []string{"yes", "no"} {
			turn := th.submit("ask rm")
			th.answer(turn, th.await(turn, "question", 1).GetStepKey(), `{"option":"`+option+`"}`)
			th.end(turn, "done")
		}
		th.end(th.submit("stop max_tokens"), "done")
		th.end(th.submit("fail it broke"), "failed")

		// Cancelled while it works and while it asks. The agent is told once each
		// time, and lives.
		turn := th.submit(lines("tool one", "hang"))
		th.said(turn, "hanging")
		w.cancel(turn)
		th.end(turn, "cancelled")
		turn = th.submit("ask deploy")
		th.await(turn, "question", 1)
		w.cancel(turn)
		th.end(turn, "cancelled")
		th.end(th.submit("recall"), "done")
		if n := len(m.sent("cancel")); n != 2 {
			t.Errorf("the agent got session/cancel %d times, want 2", n)
		}
		if n := len(m.sent("start")); n != 1 {
			t.Errorf("the agent was started %d times, want once", n)
		}
		w.check("coder", outcome)
	})
}

// Agents don't always keep to the protocol. What such a one does is stored as
// far as it can be read, and the same in every language. The turn that starts an
// agent which can't be started says so, and so does one whose agent ends.
func TestConformanceACPOddAgent(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		m := newMachine(t)
		o := w.coder(m)
		missing, locked := o.runtimes[0], o.runtimes[0]
		missing.Name, missing.Command = "missing", []string{"/no/such/agent"}
		locked.Name, locked.Command = "locked", append(slices.Clone(o.runtimes[0].Command), "-auth")
		o.runtimes = append(o.runtimes, missing, locked)
		w.start(s, "a", o)
		th := w.thread("root", "coder")
		th.end(th.submit(lines(
			`update {"sessionUpdate":"tool_call","toolCallId":"no title","kind":"dance","rawInput":{"b":1.50,"a":[null,"<&>"]}}`,
			`update {"sessionUpdate":"tool_call_update","toolCallId":"no title","status":"completed","rawOutput":"\ud800 \u0000"}`,
			`update {"sessionUpdate":"usage_update","used":7}`,
			`update {"sessionUpdate":"telepathy","text":"from the future"}`,
			`update {"sessionUpdate":"available_commands_update"}`,
			"fs", "say done")), "done")
		turn := th.submit("odd rm")
		th.answer(turn, th.await(turn, "question", 1).GetStepKey(), `{"option":"maybe"}`)
		th.answer(turn, th.await(turn, "question", 2).GetStepKey(), `"yes�"`)
		th.end(turn, "done")
		th.end(th.submit(lines("say bye", "crash")), "failed")
		th.end(th.submit("recall"), "done")
		for _, name := range []string{"missing", "locked"} {
			none := w.thread(name, name)
			none.end(none.submit("say hi"), "failed")
		}
		w.check("coder-odd", outcome)
	})
}

// An agent as a child of a parent that joins it, and of one that can't.
func TestConformanceACPChild(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", w.coder(newMachine(t)))
		th := w.thread("root", "script")
		th.end(th.run(op{"op": "spawn", "key": "kid", "runtime": "coder", "script": "say from the child"}, join()), "done")
		w.check("coder-child", outcome)
	})
}

// Nobody answers the agent's question, so its turn fails, and the next one works.
func TestConformanceACPNoAnswer(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_ASK_HOLD_LIMIT=1s"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		m := newMachine(t)
		w.start(s, "a", w.coder(m))
		th := w.thread("root", "coder")
		th.end(th.submit("ask deploy"), "failed")
		th.end(th.submit("say next"), "done")
		if got := m.sent("permission cancelled"); len(got) != 1 {
			t.Errorf("the agent's request was cancelled %d times, want once", len(got))
		}
		w.check("coder-no-answer", outcome)
	})
}

// The runner and its agent are killed in the middle of a turn. The turn fails
// and its prompt isn't sent again. The next turn works, with an agent that can
// resume its session or load it, and with one that has to be told from the log
// what was said, because its files are gone.
func TestConformanceACPKilled(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 1500 * time.Millisecond})
	for _, tc := range []struct {
		name  string
		flags []string
		lost  bool
	}{{"resume", []string{"-resume", "-load"}, false}, {"load", []string{"-load"}, false}, {"seeded", []string{"-resume", "-load"}, true}} {
		t.Run(tc.name, func(t *testing.T) {
			eachSDK(t, func(t *testing.T, s sdk) {
				w := d.world(t)
				one := newMachine(t)
				a := w.start(s, "a", w.coder(one, tc.flags...))
				th := w.thread("root", "coder")
				th.end(th.submit(lines("remember blue", "write notes.txt hi", "say noted")), "done")
				lost := th.submit(lines("remember red", "tool build", "say half of it", "hang"))
				th.said(lost, "hanging")
				a.kill()

				two := machine{root: one.root, trace: one.trace + "-2"}
				if tc.lost {
					two = newMachine(t)
				}
				w.start(s, "b", w.coder(two, tc.flags...))
				th.end(lost, "failed")
				th.end(th.submit(lines("recall", "cat notes.txt")), "done")
				if got := one.sent("prompt"); len(got) != 2 {
					t.Errorf("the first runner sent %q, want 2 prompts", got)
				}
				if got := two.sent("prompt"); len(got) != 1 || !strings.HasPrefix(got[0], `"recall`) {
					t.Errorf("the second runner sent %q, want only the new prompt", got)
				}
				w.check("coder-"+tc.name, outcome)

				// The files go with the thread.
				dir := filepath.Join(two.root, th.id)
				if _, err := os.Stat(dir); err != nil {
					t.Error(err)
				}
				must(call(w.ctx, w.api.Delete, &botcorev1.DeleteRequest{ThreadId: th.id}))(t)
				w.until("the thread's directory to be removed", func() bool { _, err := os.Stat(dir); return os.IsNotExist(err) })
			})
		})
	}
}
