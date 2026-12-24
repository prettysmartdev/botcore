//go:build unix

package acp_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/acp/realagent"
)

// TestRealAgents takes the agents named in BOTCORE_ACP_REAL through the loss of
// their host, and writes a report for each. It costs model calls. The agents get
// this process's environment, so their own key variables work:
//
//	BOTCORE_ACP_REAL='claude=/path/claude-agent-acp;gemini#gemini-api-key=/path/gemini --acp' \
//	  go test ./acp -run TestRealAgents -count=1 -v -timeout 60m
//
// Each agent gets a home directory of its own. BOTCORE_ACP_REAL_FILES lists
// files to copy into it from the real one, separated by commas, for agents whose
// login is a file. BOTCORE_ACP_REAL_OUT is where the reports go.
func TestRealAgents(t *testing.T) {
	agents := realAgents(t, realagent.Env)
	out := os.Getenv(realagent.EnvOut)
	if out == "" {
		dir, err := os.MkdirTemp("", "botcore-acp-real-")
		if err != nil {
			t.Fatal(err)
		}
		out = dir
	}
	var files []string
	if v := os.Getenv(realagent.EnvFiles); v != "" {
		files = strings.Split(v, ",")
	}
	for _, a := range agents {
		t.Run(a.Name, func(t *testing.T) {
			r, err := realagent.Check(t.Context(), a, acp.NewBench(realagent.Approve), t.TempDir(), realagent.Options{
				Files: files, Logger: slog.New(slog.NewTextHandler(t.Output(), nil)),
			})
			report := filepath.Join(out, a.Name+".md")
			if werr := os.WriteFile(report, []byte(r.String()), 0o600); werr != nil {
				t.Error(werr)
			}
			t.Logf("report: %s", report)
			if err != nil {
				t.Fatal(err)
			}
			if !r.FactCameBack {
				t.Error("the agent does not know the code word any more")
			}
		})
	}
}

// TestProbeAgents shows how far the agents named in BOTCORE_ACP_PROBE get
// without a login. It has no opinion on the answers.
func TestProbeAgents(t *testing.T) {
	for _, a := range realAgents(t, "BOTCORE_ACP_PROBE") {
		t.Run(a.Name, func(t *testing.T) {
			acp.Probe(t, acp.Config{Command: a.Command, AuthMethod: a.AuthMethod}, t.TempDir())
		})
	}
}

func realAgents(t *testing.T, env string) []realagent.Agent {
	v := os.Getenv(env)
	if v == "" {
		t.Skipf("%s names no agents", env)
	}
	agents, err := realagent.ParseAgents(v)
	if err != nil {
		t.Fatal(err)
	}
	return agents
}

// TestCheckItself runs the check with the test agent. That shows that the check
// works, and nothing about real agents.
func TestCheckItself(t *testing.T) {
	agent := realagent.Agent{Name: "stand-in", Command: []string{acp.AgentPath(), "-resume", "-load"}}
	r, err := realagent.Check(t.Context(), agent, acp.NewBench(realagent.Approve), t.TempDir(), realagent.Options{
		Logger: slog.New(slog.DiscardHandler),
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
