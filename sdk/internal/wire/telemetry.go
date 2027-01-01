package wire

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// This file is the one place in the SDK that names what it measures: every span
// with its attributes, and every metric with its labels. It uses only the API of
// OpenTelemetry. What becomes of the data is up to the program. Without providers
// in it nothing is recorded, and what is left is the passing on of a trace that
// somebody else began.
//
// The SDK for TypeScript has the same names, in ts/src/wire/telemetry.ts. The keys
// are also those of botcore's own spans. A new one goes in all of them, and in the
// tables of aspec/devops/operations.md. It is an id, a number or one of a few words.
// It is never input, output, a result, a ref, a token, a grant or the text of an
// error, and no name that somebody has chosen: a tenant and a runtime have the
// identifiers that botcore makes for them, and a step's key isn't there at all.
//
// It is also the one place that calls a provider. That is code of the program's, or
// of somebody else's, and whatever it does must not change what becomes of a turn.
// So each function here that calls one goes on when it panics, as if there were no
// provider. The rest of the SDK can rely on it.

// scopeName names the code that the data comes from.
const scopeName = "github.com/prettysmartdev/botcore/sdk"

// The names of a runner's spans.
const (
	// SpanTurn is one run of a turn on a runner.
	SpanTurn = "turn"
	// SpanStep is a step whose work the runner does. The ones after it are those
	// whose work botcore does.
	SpanStep  = "step"
	SpanAsk   = "ask"
	SpanSteer = "steer"
	SpanSpawn = "spawn"
	SpanJoin  = "join"
)

// The names of a client's spans, one for each kind of call.
const (
	SpanCreate       = "client.create"
	SpanSubmit       = "client.submit"
	SpanAnswer       = "client.answer"
	SpanCancel       = "client.cancel"
	SpanDelete       = "client.delete"
	SpanEvents       = "client.events"
	SpanPutBot       = "client.put_bot"
	SpanGetBot       = "client.get_bot"
	SpanListThreads  = "client.list_threads"
	SpanListTurns    = "client.list_turns"
	SpanListRunners  = "client.list_runners"
	SpanListTenants  = "client.list_tenants"
	SpanListRuntimes = "client.list_runtimes"
	// SpanSubscribe is the making of one connection for a subscription, and ends
	// when the first message is there.
	SpanSubscribe = "client.subscribe"
)

// What became of a turn or a step, for Attrs.Status. The metric of the turns has
// the same words.
const (
	StatusDone      = "done"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
	StatusParked    = "parked"
	// StatusReplayed is a step that was not run, because its result was stored.
	StatusReplayed = "replayed"
	// StatusUnknown is work that may be done or not: a Once step whose outcome is
	// unknown, or a turn whose end botcore didn't confirm.
	StatusUnknown = "unknown"
	// StatusLost means that the runner doesn't have the thread any more, or gave the
	// turn up because it couldn't be sure of that. It runs again.
	StatusLost = "lost"
	// StatusStopped means that the runner stops and leaves the turn to another one.
	StatusStopped = "stopped"
)

// Attrs is what a span says about itself. Only what is set is recorded. There is
// no way to add anything else, so this is all that can get out.
type Attrs struct {
	Thread core.ThreadID
	Turn   core.TurnID
	// TenantID and RuntimeID are the identifiers that came with the turn.
	TenantID, RuntimeID string
	Mode                string // of a submit
	Effect              string // of a step
	Status              string // of a turn or a step
	Outcome             string // of a client's call, one of a few words
	Attempt             int
}

// The keys of the attributes, and the labels of the metrics.
const (
	keyThread  = "botcore.thread.id"
	keyTurn    = "botcore.turn.id"
	keyTenant  = "botcore.tenant.id"
	keyRuntime = "botcore.runtime.id"
	keyMode    = "botcore.submit.mode"
	keyEffect  = "botcore.step.effect"
	keyStatus  = "botcore.status"
	keyOutcome = "botcore.outcome"
	keyAttempt = "botcore.attempt"
	// keyError has the code of an error, such as "busy".
	keyError = "error.type"

	labelRuntime = "runtime_id"
	labelStatus  = "status"
)

func (a Attrs) list() []attribute.KeyValue {
	var out []attribute.KeyValue
	for _, s := range [...]struct{ key, value string }{{keyThread, ident(string(a.Thread))}, {keyTurn, ident(string(a.Turn))}, {keyTenant, identifier(tenantPrefix, a.TenantID)},
		{keyRuntime, identifier(runtimePrefix, a.RuntimeID)}, {keyMode, a.Mode}, {keyEffect, a.Effect}, {keyStatus, a.Status}, {keyOutcome, a.Outcome}} {
		if s.value != "" {
			out = append(out, attribute.String(s.key, s.value))
		}
	}
	if a.Attempt != 0 {
		out = append(out, attribute.Int(keyAttempt, a.Attempt))
	}
	return out
}

// ident leaves out what doesn't have the form of botcore's ids, a UUID in small
// letters. A client's caller can have taken it from a request, where anything can be
// in its place, such as a token.
func ident(id string) string {
	if len(id) != 36 {
		return ""
	}
	for i, c := range []byte(id) {
		if dash := i == 8 || i == 13 || i == 18 || i == 23; dash != (c == '-') || !dash && (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return ""
		}
	}
	return id
}

// identifier leaves out what doesn't have the form of the identifiers that botcore makes
// for names: the prefix and 16 hexadecimal digits. So no name can get out, whatever
// is sent in the place of one.
func identifier(prefix, id string) string {
	digits, ok := strings.CutPrefix(id, prefix)
	if !ok || len(digits) != 16 {
		return ""
	}
	for _, c := range []byte(digits) {
		if (c < 'a' || c > 'f') && (c < '0' || c > '9') {
			return ""
		}
	}
	return id
}

const (
	tenantPrefix  = "t_"
	runtimePrefix = "r_"
	// unnamed is the label of a runtime whose identifier the runner doesn't know, because
	// botcore is older than the field that has it or couldn't read it. botcore's own metrics have the same word.
	unnamed = "other"
)

// The words for an error that isn't botcore's.
const (
	errorUnreachable = "unreachable"
	errorDeadline    = "deadline_exceeded"
	errorCancelled   = string(core.CodeCancelled)
	errorOther       = "other"
)

// errorType names a kind of error, and never has a part of its text.
func errorType(err error) string {
	var e *core.Error
	if errors.As(err, &e) {
		switch e.Code {
		case core.CodeLeaseLost, core.CodeParked, core.CodeBusy, core.CodeDenied, core.CodeNotFound, core.CodeUnsupportedVersion,
			core.CodeOutcomeUnknown, core.CodeInvalid, core.CodeLimitExceeded, core.CodeHasChildren, core.CodeInternal, core.CodeUnavailable,
			core.CodeCancelled:
			return string(e.Code)
		}
		return errorOther // a runtime can make a code of its own
	}
	switch {
	case IsTransport(err):
		return errorUnreachable
	case errors.Is(err, context.DeadlineExceeded):
		return errorDeadline
	}
	return errorOther
}

// Aborted reports whether err says no more than that the caller ended ctx itself,
// before a deadline did.
func Aborted(ctx context.Context, err error) bool {
	// The cause comes first. It is the caller's own, and if err is that, nothing of it is read.
	return err != nil && errors.Is(ctx.Err(), context.Canceled) && (errors.Is(err, context.Cause(ctx)) || errors.Is(err, context.Canceled))
}

// survive goes on after a panic of a provider's. Defer it. It tells OpenTelemetry's
// handler of errors, without the value of the panic, which can have anything in it.
func survive(doing string) {
	if v := recover(); v != nil {
		report(fmt.Errorf("botcore: a provider of telemetry panicked with a %T while %s", v, doing))
	}
}

func report(err error) {
	defer func() { _ = recover() }() // the handler is the program's too
	otel.Handle(err)
}

// Telemetry records what a runner or a client does.
type Telemetry struct {
	tracer                      trace.Tracer
	turns, reconnects, restarts metric.Int64Counter

	slots func() *slots // only a runner has some
}

// newTelemetry uses the global provider in the place of one that is nil. A program
// can also set that one later.
func newTelemetry(tp trace.TracerProvider, mp metric.MeterProvider) *Telemetry {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	m := meter(mp)
	return &Telemetry{
		tracer:     tracer(tp),
		turns:      counter(m, "botcore_sdk_turns_total", "{turn}", "Runs of turns that ended on the runner, by how they did."),
		reconnects: counter(m, "botcore_sdk_reconnects_total", "{reconnect}", "How often the runner's connection to botcore broke."),
		restarts:   counter(m, "botcore_sdk_stream_restarts_total", "{restart}", "How often the connection of a subscription broke."),
		slots:      sync.OnceValue(func() *slots { return slotsOf(mp) }),
	}
}

func tracer(p trace.TracerProvider) (t trace.Tracer) {
	defer func() {
		if t == nil {
			t = tracenoop.Tracer{}
		}
	}()
	defer survive("making a tracer")
	return p.Tracer(scopeName)
}

func meter(p metric.MeterProvider) (m metric.Meter) {
	defer func() {
		if m == nil {
			m = metricnoop.Meter{}
		}
	}()
	defer survive("making a meter")
	return p.Meter(scopeName)
}

func counter(m metric.Meter, name, unit, help string) (c metric.Int64Counter) {
	defer func() {
		if c == nil {
			c = metricnoop.Int64Counter{}
		}
	}()
	defer survive("making a counter")
	c, err := m.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(help))
	if err != nil {
		report(err)
		return nil
	}
	return c
}

func add(c metric.Int64Counter, o ...metric.AddOption) {
	defer survive("counting")
	c.Add(context.Background(), 1, o...)
}

// slots counts the threads of all runners in the program that record with the same
// provider. The provider asks for the numbers when it needs them. So they are right
// also if it came after the runners.
type slots struct {
	held, max atomic.Int64
	register  sync.Once
}

// unset is the global provider of a program that has set none yet. When the program
// sets one, it makes the instruments that unset was asked for in that one too.
var unset = otel.GetMeterProvider()

// allSlots has the slots of each provider: a program has one, or a few. A provider is
// asked to make the gauges only once, because the SDK of OpenTelemetry takes no second
// callback for the same gauge.
var allSlots struct {
	sync.Mutex
	of  map[metric.MeterProvider]*slots
	set metric.MeterProvider // the first one that the program has set, which takes over from unset
}

// slotsOf returns those of a provider, which it tells of them the first time.
func slotsOf(p metric.MeterProvider) *slots {
	s := &slots{}
	if usable(p) {
		s = slotsIn(p)
	}
	s.register.Do(func() {
		m := meter(p)
		observe(m, "botcore_sdk_threads_held", "{thread}", "Threads that the runner holds, those between turns included.",
			func() int64 { return count(p, s, func(s *slots) int64 { return s.held.Load() }) })
		observe(m, "botcore_sdk_threads_max", "{thread}", "Threads that the runner holds at most.",
			func() int64 { return count(p, s, func(s *slots) int64 { return s.max.Load() }) })
	})
	return s
}

// slotsIn doesn't call the provider, which can wait for a callback that needs the lock.
func slotsIn(p metric.MeterProvider) *slots {
	allSlots.Lock()
	defer allSlots.Unlock()
	noteSet()
	// The gauges of unset are in this one, so they count for its runners too.
	if s := allSlots.of[unset]; s != nil && p == allSlots.set && allSlots.of[p] == nil {
		return s
	}
	s := allSlots.of[p]
	if s == nil {
		if allSlots.of == nil {
			allSlots.of = map[metric.MeterProvider]*slots{}
		}
		s = &slots{}
		allSlots.of[p] = s
	}
	return s
}

// noteSet looks whether the program has set a global provider.
func noteSet() {
	if allSlots.set != nil {
		return
	}
	if now := otel.GetMeterProvider(); usable(now) && now != unset {
		allSlots.set = now
	}
}

// count is the number that a gauge of a provider says. A program can give a provider
// to a runner before it makes it the global one. Then the same gauge is there twice in
// that provider, and only one of the two counts. So both say the sum.
func count(p metric.MeterProvider, s *slots, n func(*slots) int64) int64 {
	allSlots.Lock()
	defer allSlots.Unlock()
	noteSet()
	if usable(p) && allSlots.set != nil && (p == unset || p == allSlots.set) {
		before, after := allSlots.of[unset], allSlots.of[allSlots.set]
		if before != nil && after != nil {
			return n(before) + n(after)
		}
	}
	return n(s)
}

func usable(p metric.MeterProvider) bool { return reflect.ValueOf(p).Comparable() }

// observe makes a gauge that can be added up, over runners and over programs. That
// is what OpenTelemetry has the up-down counter for.
func observe(m metric.Meter, name, unit, help string, now func() int64) {
	defer survive("making a gauge")
	_, err := m.Int64ObservableUpDownCounter(name, metric.WithUnit(unit), metric.WithDescription(help),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(now())
			return nil
		}))
	if err != nil {
		report(err)
	}
}

// ThreadsHeld counts threads that the runner takes, or with a negative number gives
// up.
func (t *Telemetry) ThreadsHeld(n int) { t.slots().held.Add(int64(n)) }

// ThreadsMax counts the threads that a runner may hold: when it starts, and with a
// negative number when it stops.
func (t *Telemetry) ThreadsMax(n int) { t.slots().max.Add(int64(n)) }

// TurnEnded counts a run of a turn. runtimeID is the identifier that came with the
// turn, and status one of the constants above.
func (t *Telemetry) TurnEnded(runtimeID, status string) {
	id := identifier(runtimePrefix, runtimeID)
	if id == "" {
		id = unnamed
	}
	add(t.turns, metric.WithAttributes(attribute.String(labelRuntime, id), attribute.String(labelStatus, status)))
}

// Reconnect counts a work stream that broke.
func (t *Telemetry) Reconnect() { add(t.reconnects) }

func (t *Telemetry) restart() { add(t.restarts) }

// turnKey has the identity of the turn that a context belongs to. The trace doesn't
// say it: several turns can be in one.
type turnKey struct{}

// Turn begins the span of one run of a turn, below the span that botcore stored
// with the turn. Without such a one the span is the first of a new trace. A span
// that ctx has is the program's own, and counts for nothing.
func (t *Telemetry) Turn(ctx context.Context, tc TraceContext, a Attrs) (context.Context, Span) {
	ctx = propagation.TraceContext{}.Extract(Untraced(ctx), propagation.MapCarrier{"traceparent": tc.Parent, "tracestate": tc.State})
	return t.start(context.WithValue(ctx, turnKey{}, new(byte)), SpanTurn, a)
}

// spanContext names the span in ctx, which can be of any provider's.
func spanContext(ctx context.Context) (sc trace.SpanContext) {
	defer survive("asking for a span's id")
	return trace.SpanContextFromContext(ctx)
}

// Untraced is ctx without its span.
func Untraced(ctx context.Context) context.Context {
	if !spanContext(ctx).IsValid() {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
}

// Within is ctx with a span of the turn that the other context belongs to: the one
// that ctx has, if ctx belongs to the same turn and the span to its trace, or else
// the turn's own.
func Within(ctx, turn context.Context) context.Context {
	id := turn.Value(turnKey{})
	same := ctx.Value(turnKey{}) == id
	if same && spanContext(ctx).TraceID() == spanContext(turn).TraceID() {
		return ctx
	}
	ctx = trace.ContextWithSpan(ctx, trace.SpanFromContext(turn))
	if same {
		return ctx
	}
	return context.WithValue(ctx, turnKey{}, id)
}

// Named is ctx with the span that a header "traceparent" names, unless it has one
// already, or the header can't be read.
func Named(ctx context.Context, traceparent string) context.Context {
	if spanContext(ctx).IsValid() {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}

// Step begins the span of a step, below the one in ctx.
func (t *Telemetry) Step(ctx context.Context, name string, a Attrs) (context.Context, Span) {
	return t.start(ctx, name, a)
}

// Call begins the span of a client's call, below the one in ctx if there is one.
func (t *Telemetry) Call(ctx context.Context, name string, a Attrs) (context.Context, Span) {
	return t.start(ctx, name, a, clientKind...)
}

var clientKind = []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindClient)}

func (t *Telemetry) start(ctx context.Context, name string, a Attrs, o ...trace.SpanStartOption) (context.Context, Span) {
	with, s := t.begin(ctx, name, o)
	if with == nil || s == nil {
		// One that records nothing, and names the span above it.
		with, s = tracenoop.Tracer{}.Start(trace.ContextWithSpanContext(ctx, spanContext(ctx)), name)
	}
	out := Span{s}
	out.Set(a)
	return with, out
}

func (t *Telemetry) begin(ctx context.Context, name string, o []trace.SpanStartOption) (with context.Context, s trace.Span) {
	defer survive("starting a span")
	return t.tracer.Start(ctx, name, o...)
}

// Span is one that was started.
type Span struct{ s trace.Span }

// Set adds attributes.
func (s Span) Set(a Attrs) {
	defer survive("describing a span")
	if s.s.IsRecording() {
		s.s.SetAttributes(a.list()...)
	}
}

// In is ctx with this span, for a call that must outlast the context the span was
// started with.
func (s Span) In(ctx context.Context) context.Context { return trace.ContextWithSpan(ctx, s.s) }

// End ends the span of a turn or a step. Of the error, only its kind is recorded.
// The provider can take its time with it. So what the span is about has to be stored
// before.
func (s Span) End(status string, err error) {
	s.Set(Attrs{Status: status})
	switch status {
	case StatusFailed, StatusUnknown, StatusLost:
		s.fail(err)
	}
	s.end()
}

// EndCall ends the span of a client's call that was made under ctx. It failed if
// there is an error, unless the caller gave it up. It takes a pointer so that it can
// be deferred.
func (s Span) EndCall(ctx context.Context, err *error) {
	switch {
	case *err == nil:
	case Aborted(ctx, *err):
		s.note(errorCancelled)
	case errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.Is(*err, context.Cause(ctx)):
		s.fail(context.DeadlineExceeded)
	default:
		s.fail(*err)
	}
	s.end()
}

func (s Span) end() {
	defer survive("ending a span")
	s.s.End()
}

func (s Span) note(kind string) {
	defer survive("describing a span")
	if s.s.IsRecording() {
		s.s.SetAttributes(attribute.String(keyError, kind))
	}
}

func (s Span) fail(err error) {
	defer survive("describing a span")
	if s.s.IsRecording() {
		kind := errorType(err)
		s.s.SetStatus(codes.Error, kind)
		s.s.SetAttributes(attribute.String(keyError, kind))
	}
}

// maxTraceState is how long a tracestate may be. The standard asks everybody to pass
// on that much, and botcore doesn't take more. The trace goes on without a longer one.
const maxTraceState = 512

// setTrace puts the span in ctx on a request, if there is one.
func setTrace(ctx context.Context, to *connect.Header) {
	sc := spanContext(ctx)
	if !sc.IsValid() {
		return
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(context.Background(), sc), carrier)
	for k, v := range carrier {
		if k != "tracestate" || len(v) <= maxTraceState {
			to.Set(k, v)
		}
	}
}
