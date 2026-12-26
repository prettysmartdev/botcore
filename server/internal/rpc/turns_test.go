package rpc_test

import (
	"fmt"
	"strings"
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// The page token after a step fits into the next request, however long the key is
// and whatever is in it.
func TestTurnsWithTheLongestKeys(t *testing.T) {
	s := newServer(t, config.Config{}, command.AppOptions{})
	caps := &botcorev1.Capabilities{}
	work := s.work(t, "r1", caps)
	for _, in := range []string{"<", "\x01", "\"", "\u2028"} {
		thread := s.thread(t.Context(), t, "acme")
		s.submit(t.Context(), t, thread, "go")
		a := s.assigned(t, work, caps)
		const steps, long = 102, 2600
		want := map[string]bool{}
		for i := range steps {
			key := fmt.Sprintf("%03d", i)
			key += strings.Repeat(in, (long-len(key))/len(in))
			want[key] = true
			call(t, s.runtime.BeginStep, &botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Key: key,
				Step: &botcorev1.BeginStepRequest_Effect{Effect: botcorev1.Effect_EFFECT_PURE}})
		}
		for token, n := "", 0; ; n++ {
			page := call(t, s.client.ListTurns, &botcorev1.ListTurnsRequest{ThreadId: thread, PageToken: token})
			if len(page.GetTurns()) != 1 || n > 2 {
				t.Fatalf("%q: page %d has %d turns", in, n, len(page.GetTurns()))
			}
			for _, st := range page.GetTurns()[0].GetSteps() {
				delete(want, st.GetKey())
			}
			if token = page.GetTurns()[0].GetMoreSteps(); token == "" {
				break
			}
		}
		if len(want) > 0 {
			t.Errorf("%q: %d of the steps are not listed", in, len(want))
		}
		call(t, s.runtime.EndTurn, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: a.GetTurn().GetId(), Status: botcorev1.TurnStatus_TURN_STATUS_DONE})
	}
}
