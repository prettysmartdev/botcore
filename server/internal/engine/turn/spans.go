package turn

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// The spans of what a runner asks for: its steps, their text, and the turns that it
// is offered or gives back. Those of a turn's start and end are in package engine,
// which sees every way in which a turn ends. Each is recorded after the commit.

// Ways in which a turn is offered.
const (
	OfferClaimed     = "claimed"     // the thread was claimed for the runner
	OfferUndelivered = "undelivered" // the same, and the runner couldn't be reached
	OfferHeld        = "held"        // the runner had the thread already
)

// notes are what a write learns of its turn, for the span. They are nil if nothing
// is traced, and then a write goes on as if they weren't there.
type notes struct {
	tracer *telemetry.Tracer
	from   time.Time

	thread        model.Thread
	turn          model.Turn // as it was read last
	known         bool       // the step had a row
	before, after model.Step // that, and what was stored
	undone        int        // the attempt that was undone
	events, bytes int
}

func (t *Turns) notes() *notes {
	if t.o.Tracer == nil {
		return nil
	}
	return &notes{tracer: t.o.Tracer, from: t.o.Tracer.Now()}
}

// in is the transaction, and notes what is done in it. What an earlier try did is
// forgotten.
func (n *notes) in(f store.Fenced) store.Fenced {
	if n == nil {
		return f
	}
	*n = notes{tracer: n.tracer, from: n.from, thread: f.Thread()}
	return noting{f, n}
}

type noting struct {
	store.Fenced
	n *notes
}

func (f noting) Turn(ctx context.Context, id string) (model.Turn, error) {
	t, err := f.Fenced.Turn(ctx, id)
	f.n.turn = t
	return t, err
}

func (f noting) HeadTurn(ctx context.Context) (*model.Turn, error) {
	t, err := f.Fenced.HeadTurn(ctx)
	if t != nil {
		f.n.turn = *t
	}
	return t, err
}

func (f noting) Step(ctx context.Context, turn, key string) (*model.Step, error) {
	s, err := f.Fenced.Step(ctx, turn, key)
	if s != nil {
		f.n.known, f.n.before = true, *s
	}
	return s, err
}

func (f noting) PutStep(ctx context.Context, s model.Step) error {
	f.n.after = s
	return f.Fenced.PutStep(ctx, s)
}

func (f noting) UnstartTurn(ctx context.Context, turn string, most int) (int, error) {
	n, err := f.Fenced.UnstartTurn(ctx, turn, most)
	f.n.undone = n
	return n, err
}

func (f noting) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	f.n.events += len(events)
	for _, e := range events {
		f.n.bytes += len(e.Data)
	}
	return f.Fenced.Append(ctx, turn, stepKey, events...)
}

// record adds a span for the write, with a link to the one that the call was made
// in, and one to the first span of a child's turn if it made one. a has what is
// special about it.
func (n *notes) record(ctx context.Context, name string, a telemetry.Attrs, child telemetry.Span) {
	if !n.tracer.Traces(n.turn.Trace) {
		return
	}
	a.Thread, a.Turn, a.Runner = n.thread.ID, n.turn.ID, n.thread.Owner
	a.Tenant, a.Runtime = n.thread.Scope.Tenant(), n.thread.Runtime
	a.Events, a.EventBytes = n.events, n.bytes
	n.tracer.Since(n.from, n.turn.Trace, name, a, telemetry.SpanOf(ctx), child.Context()).End()
}

// begun is the span of a step that was asked for: what the journal said. child is
// the first span of the turn that a spawn made.
func (n *notes) begun(ctx context.Context, kind model.StepKind, effect model.Effect, out model.Outcome, refused error, child telemetry.Span) {
	if n == nil {
		return
	}
	a := telemetry.Attrs{Kind: string(kind), Attempt: n.before.Attempts}
	if n.after.Key != "" {
		a.Attempt = n.after.Attempts
	}
	if kind == model.KindStep {
		a.Effect = effectName(effect)
	}
	switch {
	case refused != nil:
		a.Outcome, a.Error = "refused", "limit_exceeded"
	case out.Unknown:
		a.Outcome, a.Error = "unknown", "outcome_unknown"
	case out.Parked:
		a.Outcome = "parked"
	case out.Wait > 0:
		if n.known {
			return // it asks every second, for as long as nobody answers
		}
		a.Outcome = "waiting"
	case out.Done != nil && n.known && n.before.Final():
		a.Outcome, a.Status = "stored", string(out.Done.State)
	case out.Done != nil:
		a.Outcome, a.Status = "done", string(out.Done.State)
		if out.Done.State == model.StepFailed {
			a.Error = "expired" // the only one that fails like this is a question
		}
	default:
		a.Outcome = "run"
	}
	n.record(ctx, telemetry.SpanStepBegin, a, child)
}

// committed is the span of a step's outcome. A repeat stored nothing and has none.
func (n *notes) committed(ctx context.Context) {
	if n == nil || n.after.Key == "" {
		return
	}
	a := telemetry.Attrs{Kind: string(n.after.Kind), Effect: effectName(n.after.Effect), Status: string(n.after.State), Attempt: n.after.Attempts}
	if n.after.State == model.StepFailed {
		a.Error = "failed"
	}
	n.record(ctx, telemetry.SpanStepCommit, a, telemetry.Span{})
}

// texted is the span of text that was stored, if any was.
func (n *notes) texted(ctx context.Context) {
	if n == nil || n.events == 0 {
		return
	}
	n.record(ctx, telemetry.SpanStepText, telemetry.Attrs{Attempt: n.after.Attempts}, telemetry.Span{})
}

// requeued is the span of a start that was undone, if one was.
func (n *notes) requeued(ctx context.Context, turn string) {
	if n == nil || n.undone == 0 || n.turn.ID != turn {
		return
	}
	n.record(ctx, telemetry.SpanRequeue, telemetry.Attrs{Attempt: n.undone}, telemetry.Span{})
}

// Offered records that a turn was offered, in one of the ways above. from is when
// that began. o can be nil: then none was.
func (t *Turns) Offered(from time.Time, o *model.Offer, how string) {
	if o == nil || !t.o.Tracer.Traces(o.Trace) {
		return
	}
	a := telemetry.Attrs{Thread: o.Lease.Thread, Turn: o.Turn, Runtime: o.Runtime, Runner: o.Lease.Owner, Outcome: how}
	if how == OfferUndelivered {
		a.Error = how
	}
	t.o.Tracer.Since(from, o.Trace, telemetry.SpanOffer, a).End()
}

func effectName(e model.Effect) string {
	switch e {
	case model.EffectPure:
		return "pure"
	case model.EffectIdempotent:
		return "idempotent"
	case model.EffectOnce:
		return "once"
	}
	return ""
}
