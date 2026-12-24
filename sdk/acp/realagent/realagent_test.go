//go:build unix

package realagent

import "testing"

// Agents that are named somewhere in a shell's profile don't run, and cost, with
// every "go test". Only the switch does that.
func TestOnlyTheSwitchRunsRealAgents(t *testing.T) {
	for _, tc := range []struct {
		on, agents string
		want       int
	}{{"", "", 0}, {"", "a=/bin/a", 0}, {"0", "a=/bin/a", 0}, {"1", "", 0}, {"1", "a=/bin/a;b=/bin/b", 2}} {
		env := map[string]string{EnvSwitch: tc.on, Env: tc.agents}
		agents, skip, err := named(func(k string) string { return env[k] }, Env)
		if err != nil || len(agents) != tc.want || (skip == "") != (tc.want > 0) {
			t.Errorf("%s=%q and %s=%q: %d agents, skipped because %q, %v; want %d", EnvSwitch, tc.on, Env, tc.agents, len(agents), skip, err, tc.want)
		}
	}
}
