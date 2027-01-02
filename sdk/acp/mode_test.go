package acp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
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
