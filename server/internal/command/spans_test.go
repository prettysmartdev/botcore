package command

import (
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// A line about a turn is in the runner's span if its call had one, and else in the
// turn's first one.
func TestLinesOfATurn(t *testing.T) {
	const runners = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01"
	const turns = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	for _, tc := range []struct{ call, turn, want string }{{runners, turns, runners}, {"", turns, turns}, {"", "", ""}} {
		if got := telemetry.Stored(inTurn(telemetry.Resume(t.Context(), tc.call), tc.turn)); got != tc.want {
			t.Errorf("with %q and %q: %q; want %q", tc.call, tc.turn, got, tc.want)
		}
	}
}
