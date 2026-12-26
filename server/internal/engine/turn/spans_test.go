package turn

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Without a tracer, a step costs nothing more than before.
func TestSpansOff(t *testing.T) {
	turns, ctx := &Turns{}, t.Context()
	offer := &model.Offer{Trace: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	if n := testing.AllocsPerRun(100, func() {
		n := turns.notes()
		if n.in(nil) != nil {
			t.Error("the transaction is wrapped")
		}
		n.begun(ctx, model.KindStep, model.EffectPure, model.Outcome{Run: 1}, nil, telemetry.Span{})
		n.committed(ctx)
		n.texted(ctx)
		n.requeued(ctx, "t")
		turns.Offered(time.Time{}, offer, OfferHeld)
	}); n != 0 {
		t.Errorf("%v allocations", n)
	}
}
