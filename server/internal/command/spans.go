package command

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// traceAnswer records an answer that was taken, in the trace of the turn that asked.
func (c *Commands) traceAnswer(ctx context.Context, began time.Time, trace, thread, turn string) {
	if c.o.tracer.Traces(trace) {
		c.o.tracer.Since(began, trace, telemetry.SpanAnswer, telemetry.Attrs{Thread: thread, Turn: turn}, telemetry.SpanOf(ctx)).End()
	}
}

// inTurn is ctx for a line in the log about a turn. The call can have the span of the
// runner that made it, which says more than the turn's.
func inTurn(ctx context.Context, trace string) context.Context {
	if telemetry.Stored(ctx) != "" {
		return ctx
	}
	return telemetry.Resume(ctx, trace)
}
