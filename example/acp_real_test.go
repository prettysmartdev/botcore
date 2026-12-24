//go:build unix

package example_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/acp/realagent"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The stop test for ACP: a real agent works on a real botcore, its runner is
// killed in the middle of a turn, its workspace and home directory are deleted,
// and it carries on in a second runner process with new ones. Two processes on
// one machine stand for two hosts.
//
// It needs real agents and costs model calls, so it is skipped unless
// BOTCORE_ACP_REAL names some. Install them, set the key of each one you name,
// and run it from this directory:
//
//	npm install --prefix ~/acp-agents @agentclientprotocol/claude-agent-acp \
//	  @google/gemini-cli @agentclientprotocol/codex-acp
//	B=~/acp-agents/node_modules/.bin
//	(cd .. && make postgres)
//	export BOTCORE_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5433/botcore_test?sslmode=disable'
//	export ANTHROPIC_API_KEY=...   # claude (or CLAUDE_CODE_OAUTH_TOKEN)
//	export GEMINI_API_KEY=...      # gemini
//	export CODEX_API_KEY=...       # codex (or OPENAI_API_KEY)
//	export BOTCORE_ACP_REAL="claude=$B/claude-agent-acp;gemini#gemini-api-key=$B/gemini --acp;codex#api-key=$B/codex-acp"
//	export BOTCORE_ACP_REAL_OUT=~/acp-reports
//	go test . -run TestACPRealAgents -count=1 -v -timeout 60m
//
// With BOTCORE_ACP_REAL_SDK=ts the runners are those of the TypeScript SDK, which
// need Node and `make build`. OpenCode works too, also with a model on your own
// machine: aspec/devops/localdev.md has its settings, and what was tried.
//
// The word after # is the agent's ACP authentication method. An agent gets this
// process's environment but an empty home directory. If its login is a file
// instead of a key, name the file in BOTCORE_ACP_REAL_FILES, relative to your
// home directory.
//
// With BOTCORE_ACP_REAL_KEEP=1 the files are not deleted, and the second runner
// uses the same directories. That shows for comparison what the agent's own
// resume or load gives.
//
// The test checks that each turn works and that the agent still knows a code
// word. Whether what it does afterwards is good enough to use is for you to say:
// read the report of each agent, which has every prompt and answer and what the
// second agent was told.
func TestACPRealAgents(t *testing.T) {
	realagent.Test(t, func(t *testing.T) realagent.Bench { return realACPBench(t) })
}

func realACPBench(t *testing.T) *acpBench {
	b := newACPBench(t, 10*time.Second)
	b.ts = os.Getenv("BOTCORE_ACP_REAL_SDK") == "ts"
	return b
}

// The same agents are cancelled in the middle of a turn. They have to stop, and
// to carry on in the same session with the next turn.
func TestACPRealAgentsCancelled(t *testing.T) {
	agents, err := realagent.ParseAgents(os.Getenv(realagent.Env))
	if err != nil {
		t.Fatal(err)
	}
	if len(agents) == 0 {
		t.Skipf("%s names no agents", realagent.Env)
	}
	for _, a := range agents {
		t.Run(a.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
			defer cancel()
			b := realACPBench(t)
			h, err := realagent.NewHost(a, t.TempDir(), realagent.Files())
			if err == nil {
				err = b.Use(h)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer b.Kill()
			// The first event of a type that the turn has, once it has one.
			wait := func(turn core.TurnID, typ string) core.Event {
				t.Helper()
				for ; ; time.Sleep(50 * time.Millisecond) {
					events, err := b.Events(ctx)
					if err != nil {
						t.Fatal(err)
					}
					for _, e := range events {
						if e.Turn == turn && e.Type == typ {
							return e
						}
						if e.Turn == turn && e.Type == "turn.ended" {
							t.Fatalf("the turn ended without %s: %s", typ, e.Data)
						}
					}
				}
			}
			turn, err := b.Submit(ctx, "The code word is heron-4417. Without using a tool, tell me a story of a thousand words about a heron.")
			if err != nil {
				t.Fatal(err)
			}
			wait(turn, "step.text")
			cancelled := time.Now()
			if err := b.c.CancelTurn(ctx, turn); err != nil {
				t.Fatal(err)
			}
			if end := wait(turn, "turn.ended"); !strings.Contains(string(end.Data), `"cancelled"`) {
				t.Errorf("the cancelled turn ended with %s", end.Data)
			}
			t.Logf("it ended %s after the cancel", time.Since(cancelled).Round(time.Millisecond))

			next, err := b.Submit(ctx, "Forget the story. What is the code word? Answer in one short sentence.")
			if err != nil {
				t.Fatal(err)
			}
			end := wait(next, "turn.ended")
			said := wait(next, acp.EventMessage)
			if !strings.Contains(string(end.Data), `"done"`) || !strings.Contains(string(said.Data), "heron-4417") {
				t.Errorf("the next turn ended with %s and said %s", end.Data, said.Data)
			}
			events, err := b.Events(ctx)
			if err != nil {
				t.Fatal(err)
			}
			sessions := 0
			for _, e := range events {
				if e.Type == acp.EventSession {
					sessions++
					t.Logf("session: %s", e.Data)
				}
			}
			if sessions != 1 {
				t.Errorf("the agent had %d sessions, so it did not get over the cancel by itself", sessions)
			}
		})
	}
}

// This runs the stop test with the test agent. It shows that the test works,
// and says nothing about real agents.
func TestFailureACPStopTestWithStandIn(t *testing.T) {
	t.Run("files lost", func(t *testing.T) { standInStopTest(t, false) })
	t.Run("files kept", func(t *testing.T) { standInStopTest(t, true) })
}

func standInStopTest(t *testing.T, keep bool) {
	_, agent := acpBinaries(t)
	b := newACPBench(t, 0)
	r, err := realagent.Check(testContext(t), realagent.Agent{Name: "stand-in", Command: []string{agent, "-resume", "-load"}}, b, t.TempDir(), realagent.Options{
		Keep: keep,
		Prompts: func(fact string) realagent.Prompts {
			return realagent.Prompts{
				Plant:    "remember " + fact + "\nask write\nwrite notes.txt plan",
				Long:     "tool one\ntool two\nhang",
				Recall:   "recall\ncat notes.txt",
				Continue: "write chapter-03.txt x\nsay done",
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	path, notes := acp.PathSeeded, "notes.txt is missing"
	if keep {
		path, notes = acp.PathResume, "notes.txt: plan"
	}
	if !r.KilledMidTurn || !r.FactCameBack || r.Restored.Path != path {
		t.Errorf("the report is %+v", r)
	}
	if len(r.Turns) != 4 || r.Turns[1].Status != "failed" || !strings.Contains(r.Turns[2].Reply, notes) {
		t.Errorf("the turns are %+v", r.Turns)
	}
	if strings.Contains(r.Transcript, "[Tool] two (completed)") == keep {
		t.Errorf("the transcript is %q", r.Transcript)
	}
	if len(b.e.runners) != 2 {
		t.Errorf("%d runners were used, want 2", len(b.e.runners))
	}
}

// acpBench is a thread on a real botcore. Each host gets a runner process.
type acpBench struct {
	e   *env
	c   *client.Client
	th  core.ThreadID // made by the first Use
	run *proc
	ts  bool // the runners are those of the TypeScript SDK
}

func newACPBench(t *testing.T, leaseTTL time.Duration) *acpBench {
	e := newEnv(t, envOptions{leaseTTL: leaseTTL})
	return &acpBench{e: e, c: e.client(0)}
}

func (b *acpBench) Use(h realagent.Host) error {
	raw, err := json.Marshal(h)
	if err != nil {
		return err
	}
	if b.th == "" {
		b.th, err = b.c.Create(b.e.t.Context(), client.NewThread{Scope: core.Scope{"acme"}, Runtime: h.Agent.Name})
		if err != nil {
			return err
		}
	}
	runner, _ := acpBinaries(b.e.t)
	var args []string
	if b.ts {
		runner, args = "node", []string{"--enable-source-maps", "../ts/dist/e2e/acprunner.js"}
	}
	b.run = b.e.acpRunner(runner, []string{
		"BOTCORE_URL=" + b.e.urls[0], "BOTCORE_TOKEN=" + token, "EXAMPLE_ACP_HOST=" + string(raw),
	}, args...)
	return nil
}

func (b *acpBench) Submit(ctx context.Context, text string) (core.TurnID, error) {
	got, err := b.c.Submit(ctx, b.th, client.Input{Text: text})
	return got.Turn, err
}

func (b *acpBench) Answer(ctx context.Context, turn core.TurnID, key string, answer json.RawMessage) error {
	_, err := b.c.Answer(ctx, b.th, turn, key, answer)
	return err
}

// Kill also makes sure that the runner is not started again.
func (b *acpBench) Kill() { b.run.stop() }

func (b *acpBench) Events(ctx context.Context) ([]core.Event, error) {
	return readLog(ctx, b.c, b.th)
}
