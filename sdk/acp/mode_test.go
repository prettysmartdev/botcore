package acp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A session is in the mode of the Config after every way in which it is opened. The
// test agent begins each opening in "careful", as a real agent can.
func TestMode(t *testing.T) {
	free := change{cfg: func(c *Config) { c.Mode = "free" }}
	for _, c := range []struct {
		name  string
		flags []string
		path  string
	}{
		{"resume", []string{"-modes", "-resume"}, PathResume},
		{"load", []string{"-modes", "-load"}, PathLoad},
		{"seeded", []string{"-modes"}, PathSeeded},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, free, c.flags...)
			f.must("whichmode")
			if got := f.said(); got != "mode: free" {
				t.Errorf("in a new session the agent said %q", got)
			}
			f.restart()
			f.must("whichmode")
			f.wantPath(c.path)
			if got := f.said(); got != "mode: free" {
				t.Errorf("after %s the agent said %q", c.path, got)
			}
		})
	}

	// Without a mode nothing is set, and no request for it is sent.
	f := newFixture(t, change{}, "-modes")
	f.must("whichmode")
	if got := f.said(); got != "mode: careful" {
		t.Errorf("without a mode the agent said %q", got)
	}
	f = newFixture(t, change{})
	f.must("say fine")

	// The mode that the session is in already isn't set again.
	f = newFixture(t, change{cfg: func(c *Config) { c.Mode = "careful" }}, "-modes")
	f.must("whichmode")
	if got := f.said(); got != "mode: careful" {
		t.Errorf("the agent said %q", got)
	}
}

// No prompt runs in another mode than the one of the Config: the turn fails, and the
// agent gets no prompt.
func TestModeRefused(t *testing.T) {
	for _, c := range []struct {
		name, mode, want string
		flags            []string
	}{
		{"not offered", "wild", `session/set_mode: the agent doesn't offer the mode "wild" for this session. It has: careful, free`, []string{"-modes"}},
		{"no modes", "free", "session/set_mode: ", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			trace := filepath.Join(t.TempDir(), "trace")
			f := newFixture(t, change{cfg: func(cfg *Config) { cfg.Mode = c.mode }}, append(c.flags, "-trace", trace)...)
			f.fails(c.want, "say not this")
			f.fails(c.want, "say nor this") // the turn after it isn't let through either
			if got, _ := os.ReadFile(trace); strings.Contains(string(got), "prompt") {
				t.Errorf("the agent got a prompt:\n%s", got)
			}
		})
	}
}

// A session that was opened again and then doesn't take the mode stays the thread's
// session. The turn fails, and the next one opens the same session and sets the mode:
// nothing is seeded from the log, which has less than the agent knows.
func TestModeFailsAfterReopen(t *testing.T) {
	for _, path := range []string{PathResume, PathLoad} {
		for _, how := range []string{"refuse", "dead"} {
			t.Run(path+" "+how, func(t *testing.T) {
				dir := t.TempDir()
				trace, stumbled := filepath.Join(dir, "trace"), filepath.Join(dir, "stumbled")
				c := change{cfg: func(c *Config) { c.Mode, c.StartTimeout = "free", 2*time.Second }}
				f := newFixture(t, c, "-modes", "-"+path, "-trace", trace, "-stumble", how+":"+stumbled)
				f.must("remember blue", "whichmode")
				first := f.Refs()[RefSession].Value
				f.restart()

				want := map[string]string{"refuse": "session/set_mode: ", "dead": "session/set_mode: the agent did not answer within 2s"}[how]
				f.fails(want, "say in the wrong mode")
				if _, err := os.Stat(stumbled); err != nil {
					t.Fatalf("the agent took the mode: %v", err)
				}
				if got, _ := os.ReadFile(trace); strings.Contains(string(got), "in the wrong mode") {
					t.Errorf("the agent got the prompt:\n%s", got)
				}
				if now := f.Refs()[RefSession].Value; now != first {
					t.Errorf("the session was %s and is %s", first, now)
				}

				f.must("recall", "whichmode")
				f.wantPath(path)
				if now := f.Refs()[RefSession].Value; now != first {
					t.Errorf("the session was %s and is %s", first, now)
				}
				if said := allSaid(f); !strings.Contains(said, "facts [blue]") || !strings.Contains(said, "seeded false") || !strings.Contains(said, "mode: free") {
					t.Errorf("the agent said %q", said)
				}
			})
		}
	}
}

// allSaid is every message of the last turn.
func allSaid(f *fixture) string {
	f.t.Helper()
	var all []string
	events := f.Events()
	turn := events[len(events)-1].Turn
	for _, e := range events {
		if e.Turn == turn && e.Type == EventMessage {
			all = append(all, string(e.Data))
		}
	}
	return strings.Join(all, "\n")
}

// An agent that leaves the first session/set_mode without an answer is asked once
// more, and the turn runs in the mode.
func TestModeAskedAgain(t *testing.T) {
	for _, path := range []string{PathResume, PathLoad} {
		t.Run(path, func(t *testing.T) {
			stumbled := filepath.Join(t.TempDir(), "stumbled")
			c := change{cfg: func(c *Config) { c.Mode, c.StartTimeout = "free", 2*time.Second }}
			f := newFixture(t, c, "-modes", "-"+path, "-stumble", "hang:"+stumbled)
			f.must("remember blue", "whichmode")
			first := f.Refs()[RefSession].Value
			f.restart()
			f.must("recall", "whichmode")
			f.wantPath(path)
			if _, err := os.Stat(stumbled); err != nil {
				t.Fatalf("the agent answered the first request: %v", err)
			}
			if said, now := allSaid(f), f.Refs()[RefSession].Value; now != first || !strings.Contains(said, "facts [blue]") || !strings.Contains(said, "mode: free") {
				t.Errorf("the session was %s and is %s, and the agent said %q", first, now, said)
			}
		})
	}
}
