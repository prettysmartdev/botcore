package engine

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// Without a tracer and without metrics, what became of a turn costs nothing to not
// record.
func TestSpansOff(t *testing.T) {
	e, s, ctx := &Engine{}, &measured{}, t.Context()
	const trace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	did := &noted{was: make([]turnWas, 2), Committed: store.Committed{Turns: []store.TurnChange{{Turn: "t", Status: model.TurnRunning, Trace: trace}, {Turn: "t", Status: model.TurnDone, Trace: trace}}}}
	running := []store.RunningTurn{{Turn: "t", Trace: trace}}
	if n := testing.AllocsPerRun(100, func() {
		s.count(did)
		s.trace(ctx, time.Time{}, did)
		e.traceCancel(ctx, time.Time{}, running)
		e.traceWake(bus.Stored).End()
	}); n != 0 {
		t.Errorf("%v allocations", n)
	}
}
