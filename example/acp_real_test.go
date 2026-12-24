//go:build unix

package example_test

import (
	"context"
	"encoding/json"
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
	realagent.Test(t, func(t *testing.T) realagent.Bench {
		return newACPBench(t, 10*time.Second)
	})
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
	b.run = b.e.acpRunner(runner, []string{
		"BOTCORE_URL=" + b.e.urls[0], "BOTCORE_TOKEN=" + token, "EXAMPLE_ACP_HOST=" + string(raw),
	})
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
