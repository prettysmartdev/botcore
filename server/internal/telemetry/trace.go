package telemetry

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// The names of the spans of a turn.
const (
	// SpanSubmit is the first of a turn, and ends when the input is stored. All
	// others of the turn are below it.
	SpanSubmit = "submit"
	// SpanQueue is the time in the queue until the turn first started.
	SpanQueue = "queue"
	// SpanOffer is what it took to claim the thread for a runner and to offer it the
	// turn, or to offer it to the runner that has the thread.
	SpanOffer = "offer"
	// SpanStart is an attempt that begins: a runner has accepted the turn.
	SpanStart = "start"
	// SpanStepBegin is what the journal said when a runner asked to run a step.
	SpanStepBegin = "step.begin"
	// SpanStepCommit is the outcome of a step, with its events.
	SpanStepCommit = "step.commit"
	// SpanStepText is a piece of a step's text that was stored.
	SpanStepText = "step.text"
	// SpanSteer, SpanCancel and SpanAnswer are what somebody sent to the turn.
	SpanSteer  = "steer"
	SpanCancel = "cancel"
	SpanAnswer = "answer"
	// SpanRequeue is an attempt that was undone, because its runner never began.
	SpanRequeue = "requeue"
	// SpanEnd is the end of the turn.
	SpanEnd = "end"
)

// The names of the spans for the work besides turns.
const (
	SpanInboxMove   = "inbox.move"   // rows of one thread go from the inbox to the queue
	SpanOutboxSend  = "outbox.send"  // one job goes to a queue of an app's
	SpanSweep       = "sweep"        // a look for threads that are ready
	SpanFeedRead    = "feed.read"    // of what is new, for all live readers
	SpanFeedCatchUp = "feed.catchup" // of a page for one reader that is behind
	SpanBusWake     = "bus.wake"     // a message of another instance
)

// SpanNames lists them.
func SpanNames() []string {
	return []string{SpanSubmit, SpanQueue, SpanOffer, SpanStart, SpanStepBegin, SpanStepCommit, SpanStepText, SpanSteer, SpanCancel, SpanAnswer,
		SpanRequeue, SpanEnd, SpanInboxMove, SpanOutboxSend, SpanSweep, SpanFeedRead, SpanFeedCatchUp, SpanBusWake}
}

// EventTakeover is an event of SpanStart: the runner that had the turn was lost.
const EventTakeover = "takeover"

// Attrs is what a span or an event of one says about itself. Only what is set is
// recorded. There is no way to add anything else, so this is all that can get out.
// Nothing here is a text of a caller's: the names of the tenant, the runtime and the
// runner don't get out, but the identifiers of IDs in their place.
type Attrs struct {
	Thread, Turn string // ids
	Tenant       string // the name
	Runtime      string // the name
	Origin       string // OriginAPI, OriginApp or OriginChild
	Mode         string // of a submit
	Runner       string // the name under which it owns threads
	Kind         string // of a step
	Effect       string // of a step
	Status       string // of a turn or a step
	Outcome      string // one of a few words that say what became of it
	Bus          string // the kinds of a message of the bus
	// Error is a code or a word of botcore's own for what went wrong, and never the
	// text of an error: that can hold what a caller sent. It marks the span as failed.
	Error      string
	Attempt    int
	Count      int // of what the work was about, such as threads or rows
	Events     int // stored in the log
	EventBytes int // of their data
	InputBytes int
}

// The keys of the attributes.
const (
	keyThread     = "botcore.thread.id"
	keyTurn       = "botcore.turn.id"
	keyTenant     = "botcore.tenant.id"
	keyRuntime    = "botcore.runtime.id"
	keyOrigin     = "botcore.origin"
	keyMode       = "botcore.submit.mode"
	keyRunner     = "botcore.runner.id"
	keyKind       = "botcore.step.kind"
	keyEffect     = "botcore.step.effect"
	keyStatus     = "botcore.status"
	keyOutcome    = "botcore.outcome"
	keyBus        = "botcore.bus.kinds"
	keyAttempt    = "botcore.attempt"
	keyCount      = "botcore.count"
	keyEvents     = "botcore.events.count"
	keyEventBytes = "botcore.events.bytes"
	keyInputBytes = "botcore.input.bytes"
	// keyError has the code of an error, such as "busy".
	keyError = "error.type"
)

// AttrKeys lists them.
func AttrKeys() []string {
	return []string{keyThread, keyTurn, keyTenant, keyRuntime, keyOrigin, keyMode, keyRunner, keyKind, keyEffect, keyStatus, keyOutcome,
		keyBus, keyAttempt, keyCount, keyEvents, keyEventBytes, keyInputBytes, keyError}
}

func (a Attrs) list(ids IDs) []attribute.KeyValue {
	a = a.identified(ids)
	var out []attribute.KeyValue
	for _, s := range [...]struct{ key, value string }{{keyThread, a.Thread}, {keyTurn, a.Turn}, {keyTenant, a.Tenant},
		{keyRuntime, a.Runtime}, {keyOrigin, a.Origin}, {keyMode, a.Mode}, {keyRunner, a.Runner}, {keyKind, a.Kind}, {keyEffect, a.Effect},
		{keyStatus, a.Status}, {keyOutcome, a.Outcome}, {keyBus, a.Bus}, {keyError, a.Error}} {
		if s.value != "" {
			out = append(out, attribute.String(s.key, s.value))
		}
	}
	for _, n := range [...]struct {
		key   string
		value int
	}{{keyAttempt, a.Attempt}, {keyCount, a.Count}, {keyEvents, a.Events}, {keyEventBytes, a.EventBytes}, {keyInputBytes, a.InputBytes}} {
		if n.value != 0 {
			out = append(out, attribute.Int(n.key, n.value))
		}
	}
	return out
}

// Tracer starts spans. A nil one is off.
type Tracer struct {
	t          trace.Tracer
	ids        IDs
	background float64
	chance     func() float64 // from 0 to 1, without 1
}

// NewTracer returns nil, which is off, without a provider. background is the share
// of the work besides turns that gets a span, from 0 to 1. Without ids, spans say
// nothing about tenants, runtimes and runners.
func NewTracer(p trace.TracerProvider, background float64, ids IDs) *Tracer {
	if p == nil {
		return nil
	}
	return &Tracer{t: p.Tracer(scope), ids: ids, background: background, chance: rand.Float64}
}

// Start begins a span below the one in ctx. Without one there, it does nothing.
func (t *Tracer) Start(ctx context.Context, name string, a Attrs) (context.Context, Span) {
	if t == nil || !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx, Span{}
	}
	return t.start(ctx, name, a)
}

// Submit begins the first span of a turn: below the caller's if ctx has one, and
// else in a new trace.
func (t *Tracer) Submit(ctx context.Context, a Attrs) (context.Context, Span) {
	if t == nil {
		return ctx, Span{}
	}
	return t.start(ctx, SpanSubmit, a)
}

// SubmitChild begins the first span of the turn that a spawn gives a child. It is
// in a trace of its own, with a link to the span of the spawn, which is the one in
// ctx.
func (t *Tracer) SubmitChild(ctx context.Context, a Attrs) (context.Context, Span) {
	if t == nil {
		return ctx, Span{}
	}
	from := trace.SpanContextFromContext(ctx)
	if !from.IsValid() {
		return t.start(ctx, SpanSubmit, a, trace.WithNewRoot())
	}
	return t.start(ctx, SpanSubmit, a, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: from}))
}

// Background begins a span for work that belongs to no turn, in a trace of its
// own. It does so for a share of the calls. For the others it does nothing, and
// neither does Start below them.
func (t *Tracer) Background(ctx context.Context, name string, a Attrs) (context.Context, Span) {
	if t == nil {
		return ctx, Span{}
	}
	if t.chance() >= t.background {
		if trace.SpanContextFromContext(ctx).IsValid() {
			ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
		}
		return ctx, Span{}
	}
	return t.start(ctx, name, a, trace.WithNewRoot())
}

// Record adds a span that is over, below the one in ctx. Without one there, it
// does nothing.
func (t *Tracer) Record(ctx context.Context, name string, from, to time.Time, a Attrs) {
	if t == nil || !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	_, s := t.start(ctx, name, a, trace.WithTimestamp(from))
	s.s.End(trace.WithTimestamp(to))
}

// Now is the time, for a later call of Since. Without a Tracer nobody needs it, and
// it is zero.
func (t *Tracer) Now() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

// Traces reports whether the turn with this Trace gets spans: there is a Tracer, and
// the trace is one that is recorded. That was decided once, at the submit, so all
// instances agree. Whoever asks first saves the work of finding out what a span
// would say.
func (t *Tracer) Traces(stored string) bool {
	// The last digit of the flags is odd if the trace is recorded.
	const flags = len("00-") + 32 + len("-") + 16 + len("-")
	return t != nil && len(stored) >= flags+2 && strings.IndexByte("13579bdf", stored[flags+1]) >= 0
}

// Since begins a span that says what was done for the turn with this Trace, and
// when that began. It is for a write that is committed: so what the trace says did
// happen, and the write waits for nothing. The caller ends it at once. links are
// other spans that it has to do with, such as that of the call. If the turn isn't
// traced, this does nothing.
func (t *Tracer) Since(from time.Time, stored, name string, a Attrs, links ...trace.SpanContext) Span {
	if !t.Traces(stored) {
		return Span{}
	}
	ctx := Resume(context.Background(), stored)
	parent := trace.SpanContextFromContext(ctx)
	if !parent.IsValid() {
		return Span{}
	}
	opts := []trace.SpanStartOption{trace.WithTimestamp(from)}
	for _, l := range links {
		if l.IsValid() && (l.TraceID() != parent.TraceID() || l.SpanID() != parent.SpanID()) {
			opts = append(opts, trace.WithLinks(trace.Link{SpanContext: l}))
		}
	}
	_, s := t.start(ctx, name, a, opts...)
	return s
}

// SpanOf is the span that ctx is in, for a link. It is not valid if there is none.
func SpanOf(ctx context.Context) trace.SpanContext { return trace.SpanContextFromContext(ctx) }

func (t *Tracer) start(ctx context.Context, name string, a Attrs, more ...trace.SpanStartOption) (context.Context, Span) {
	ctx, s := t.t.Start(ctx, name, more...)
	out := Span{s, t.ids}
	out.Set(a)
	return ctx, out
}

// Span is one that was started. The zero value is none, and its methods do
// nothing.
type Span struct {
	s   trace.Span
	ids IDs
}

// Recording reports whether anybody will see the span.
func (s Span) Recording() bool { return s.s != nil && s.s.IsRecording() }

// Context names the span, for a link to it. It is not valid if there is none.
func (s Span) Context() trace.SpanContext {
	if s.s == nil {
		return trace.SpanContext{}
	}
	return s.s.SpanContext()
}

// Link says that the span has to do with the turn with this Trace.
func (s Span) Link(stored string) {
	if s.Recording() && stored != "" {
		if to := trace.SpanContextFromContext(Resume(context.Background(), stored)); to.IsValid() {
			s.s.AddLink(trace.Link{SpanContext: to})
		}
	}
}

// Set adds attributes.
func (s Span) Set(a Attrs) {
	if !s.Recording() {
		return
	}
	s.s.SetAttributes(a.list(s.ids)...)
	if a.Error != "" {
		s.s.SetStatus(codes.Error, a.Error)
	}
}

// Event says that something happened during the span.
func (s Span) Event(name string, a Attrs) {
	if s.s != nil && s.s.IsRecording() {
		s.s.AddEvent(name, trace.WithAttributes(a.list(s.ids)...))
	}
}

// Fail marks the span as failed. code is a kind of error, such as those of the
// command layer, and never the text of one: that can hold what a caller sent.
func (s Span) Fail(code string) { s.Set(Attrs{Error: code}) }

// End ends the span.
func (s Span) End() {
	if s.s != nil {
		s.s.End()
	}
}
