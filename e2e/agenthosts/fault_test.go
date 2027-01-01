package agenthosts

import "testing"

func TestSoakLeaseExpiryClassification(t *testing.T) {
	const expired = "awman stopped the agent's command before it was done (lease_expired)"
	for _, tc := range []struct {
		name, message string
		want          bool
	}{
		{"owner stopped renewing", expired, true},
		{"reported command text", "agent said: " + expired, false},
		{"additional failure", expired + ": publication failed", false},
		{"superseded owner", "awman stopped the agent's command before it was done (lease_superseded)", false},
		{"unqualified code", "lease_expired", false},
		{"runtime failure", "awman stopped the agent's command before it was done (runtime_wait_failed)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := soakLost.MatchString(tc.message); got != tc.want {
				t.Errorf("soak allows %q: %v, want %v", tc.message, got, tc.want)
			}
			if lost.MatchString(tc.message) {
				t.Errorf("the general host-loss classifier accepted %q", tc.message)
			}
		})
	}
}
