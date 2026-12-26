package engine

import (
	"context"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// trace records how turns started and ended, after the commit. This sees each start
// and each end, whoever caused it. That a turn was parked is in the span of its
// step. began is when the call to the store did.
func (s *measured) trace(ctx context.Context, began time.Time, did *noted) {
	if s.tracer == nil {
		return
	}
	for i, c := range did.Turns {
		was := did.was[i]
		if !s.tracer.Traces(c.Trace) {
			continue
		}
		a := telemetry.Attrs{Thread: c.Thread.ID, Turn: c.Turn, Tenant: c.Thread.Scope.Tenant(),
			Runtime: c.Thread.Runtime, Runner: c.Thread.Owner, Events: was.events, EventBytes: was.bytes}
		switch {
		case c.Status == model.TurnRunning:
			s.traceStart(ctx, began, c, was, a)
		case c.Status.Ended():
			a.Status, a.Attempt = string(c.Status), was.attempts
			if c.Status == model.TurnFailed {
				a.Error = "failed"
				if was.lost {
					a.Error = "lost_runner"
				}
			}
			s.tracer.Since(began, c.Trace, telemetry.SpanEnd, a, telemetry.SpanOf(ctx)).End()
		}
	}
}

func (s *measured) traceStart(ctx context.Context, began time.Time, c store.TurnChange, was turnWas, a telemetry.Attrs) {
	if c.Start.First {
		// How long it was comes from the database, and when it was from this host, as
		// for all other spans. So they fit together although the clocks don't agree.
		now := time.Now()
		waited := max(c.Start.StartedAt.Sub(c.Start.QueuedAt), 0)
		s.tracer.Record(telemetry.Resume(context.Background(), c.Trace), telemetry.SpanQueue, now.Add(-waited), now,
			telemetry.Attrs{Thread: a.Thread, Turn: a.Turn, Tenant: a.Tenant, Runtime: a.Runtime})
	}
	a.Attempt = c.Start.Attempt
	switch {
	case was.lost:
		a.Outcome = "taken_over"
	case was.status == model.TurnParked:
		a.Outcome = "resumed"
	default:
		a.Outcome = "started"
	}
	span := s.tracer.Since(began, c.Trace, telemetry.SpanStart, a, telemetry.SpanOf(ctx))
	if was.lost {
		span.Event(telemetry.EventTakeover, telemetry.Attrs{Attempt: was.attempts})
	}
	span.End()
}

// traceCancel records the cancel in each turn that a runner has. One that nobody
// runs ends right after it, and its trace says so.
func (e *Engine) traceCancel(ctx context.Context, began time.Time, running []store.RunningTurn) {
	for _, r := range running {
		if e.o.Tracer.Traces(r.Trace) {
			e.o.Tracer.Since(began, r.Trace, telemetry.SpanCancel, telemetry.Attrs{Thread: r.Thread, Turn: r.Turn, Runner: r.Owner},
				telemetry.SpanOf(ctx)).End()
		}
	}
}

// traceWake is the span of a message of the bus.
func (e *Engine) traceWake(k bus.Kind) telemetry.Span {
	_, span := e.o.Tracer.Background(context.Background(), telemetry.SpanBusWake, telemetry.Attrs{})
	if span.Recording() {
		span.Set(telemetry.Attrs{Bus: kinds(k)})
	}
	return span
}

func kinds(k bus.Kind) string {
	var out []string
	for _, one := range []struct {
		kind bus.Kind
		name string
	}{{bus.Stored, "stored"}, {bus.Work, "work"}, {bus.Deleted, "deleted"}, {bus.Cancelled, "cancelled"}, {bus.Freed, "freed"}, {bus.Decided, "decided"}} {
		if k.Has(one.kind) {
			out = append(out, one.name)
		}
	}
	return strings.Join(out, ",")
}
