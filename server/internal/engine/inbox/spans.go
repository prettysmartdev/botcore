package inbox

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// moving begins the span of a move, for a share of them.
func (b *Inbox) moving(ctx context.Context, thread string) telemetry.Span {
	_, span := b.o.Tracer.Background(ctx, telemetry.SpanInboxMove, telemetry.Attrs{Thread: thread})
	return span
}

// moved ends it, with a link to each turn that got something.
func (b *Inbox) moved(span telemetry.Span, rows []store.Submitted, err error) {
	if !span.Recording() {
		return
	}
	a := telemetry.Attrs{Count: len(rows), Outcome: "moved"}
	switch {
	case errors.Is(err, store.ErrLocked):
		a.Outcome = "locked" // which is normal
	case err != nil:
		a.Outcome, a.Error = "failed", "unavailable"
	case len(rows) > 0:
		a.Tenant = rows[0].Tenant
	}
	for _, d := range rows {
		span.Link(d.Turn.Trace)
	}
	span.Set(a)
	span.End()
}

// steered records that input went to a running turn, in the trace of that one. from
// is the span of the submit, if it is known here.
func (b *Inbox) steered(began time.Time, d store.Submitted, from trace.SpanContext) {
	if d.Refused != nil || !d.Created || !d.Steered || !b.o.Tracer.Traces(d.Turn.Trace) {
		return
	}
	b.o.Tracer.Since(began, d.Turn.Trace, telemetry.SpanSteer,
		telemetry.Attrs{Thread: d.Turn.ThreadID, Turn: d.Turn.ID, Tenant: d.Tenant, Origin: d.Origin}, from).End()
}
