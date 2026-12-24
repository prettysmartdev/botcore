//go:build unix

package acp_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/acp/realagent"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// bench is a thread on the stand-in for botcore.
type bench struct {
	t   *testing.T
	th  *runtimetest.Thread
	log *slog.Logger
}

func (b *bench) Use(h realagent.Host) error {
	rt, err := h.Runtime(b.log)
	if err != nil {
		return err
	}
	if b.th == nil {
		b.th = runtimetest.Start(b.t, rt, runtimetest.Config{})
	} else {
		b.th.StartRunner(rt)
	}
	return nil
}

func (b *bench) Submit(_ context.Context, text string) (core.TurnID, error) {
	return b.th.Submit(text), nil
}

func (b *bench) Answer(_ context.Context, turn core.TurnID, key string, answer json.RawMessage) error {
	b.th.Answer(turn, key, answer)
	return nil
}

func (b *bench) Kill() { b.th.Kill() }

func (b *bench) Events(context.Context) ([]core.Event, error) { return b.th.Events(), nil }

// TestRealAgents takes the agents named in BOTCORE_ACP_REAL through the loss of
// their host without a botcore, and writes a report for each.
// TestACPRealAgents in example/ does the same on a real botcore, and says there
// how to run it. This one needs no database:
//
//	BOTCORE_ACP_REAL='claude=/path/claude-agent-acp' \
//	  go test ./acp -run TestRealAgents -count=1 -v -timeout 60m
func TestRealAgents(t *testing.T) {
	realagent.Test(t, func(t *testing.T) realagent.Bench {
		return &bench{t: t, log: slog.New(slog.NewTextHandler(t.Output(), nil))}
	})
}

// TestProbeAgents shows how far the agents named in BOTCORE_ACP_PROBE get
// without a login. It has no opinion on the answers.
func TestProbeAgents(t *testing.T) {
	agents, err := realagent.ParseAgents(os.Getenv("BOTCORE_ACP_PROBE"))
	if err != nil {
		t.Fatal(err)
	}
	if len(agents) == 0 {
		t.Skip("BOTCORE_ACP_PROBE names no agents")
	}
	for _, a := range agents {
		t.Run(a.Name, func(t *testing.T) {
			acp.Probe(t, acp.Config{Command: a.Command, AuthMethod: a.AuthMethod}, t.TempDir())
		})
	}
}

// TestCheckItself runs the check with the test agent. That shows that the check
// works, and nothing about real agents.
func TestCheckItself(t *testing.T) {
	agent := realagent.Agent{Name: "stand-in", Command: []string{acp.AgentPath(), "-resume", "-load"}}
	r, err := realagent.Check(t.Context(), agent, &bench{t: t, log: slog.New(slog.DiscardHandler)}, t.TempDir(), realagent.Options{
		Prompts: func(fact string) realagent.Prompts {
			return realagent.Prompts{
				Plant:    "remember " + fact + "\nask write\nwrite notes.txt plan\nsay noted",
				Long:     "tool one\ntool two\nhang",
				Recall:   "recall\ncat notes.txt",
				Continue: "write chapter-03.txt x\nsay done",
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !r.KilledMidTurn || !r.FactCameBack || r.Restored.Path != acp.PathSeeded || len(r.Restored.Tried) != 2 {
		t.Errorf("report is %+v", r)
	}
	text := r.String()
	for _, want := range []string{"notes.txt is missing", "[Tool] two (completed)", "chapter-03.txt", "lost its runner", "To be filled in"} {
		if !strings.Contains(text, want) {
			t.Errorf("the report lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(strings.Join(r.Files, " "), "notes.txt") {
		t.Errorf("the first host's files are on the second: %q", r.Files)
	}
}

func TestParseAgents(t *testing.T) {
	got, err := realagent.ParseAgents("a=x --y; b#m=z ;")
	if err != nil || len(got) != 2 || got[0].Command[1] != "--y" || got[1].AuthMethod != "m" || got[1].Name != "b" {
		t.Errorf("got %+v, %v", got, err)
	}
	for _, bad := range []string{"a", "=x", "a="} {
		if _, err := realagent.ParseAgents(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
