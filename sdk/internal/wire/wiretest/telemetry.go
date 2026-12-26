package wiretest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// Telemetry is a tracer provider and a meter provider that keep in memory what they
// get. The SDK's module doesn't depend on the SDK of OpenTelemetry, also not in its
// tests. The conformance suite runs with the real one.
type Telemetry struct {
	tracenoop.TracerProvider

	// Panics is a call that panics, one of Hostile. "nil" is one that returns nil.
	Panics string
	// OnEnd is called for each span that ends, before that returns. It may take time.
	OnEnd func(name string)

	mu     sync.Mutex
	spans  []*memorySpan
	totals map[string]int64
	gauges map[string]metric.Int64Callback
}

// Hostile are the calls that a provider can panic in.
var Hostile = []string{"tracer", "start", "nil", "context", "recording", "attributes", "status", "end", "meter", "instrument", "add"}

func (t *Telemetry) at(call string) {
	if t.Panics == call {
		panic("bad provider: tr0ub4dor")
	}
}

// Span is what a span has recorded.
type Span struct {
	Name    string
	Context trace.SpanContext
	Parent  trace.SpanContext // invalid for the first of a trace
	Kind    trace.SpanKind
	Attrs   map[string]any
	Error   string // the description of an error status
	Ended   bool
}

// Traceparent is the header that names the span.
func (s Span) Traceparent() string {
	return fmt.Sprintf("00-%s-%s-%s", s.Context.TraceID(), s.Context.SpanID(), s.Context.TraceFlags())
}

// Spans returns the spans with one of the names, in the order in which they began.
// Without a name it returns all.
func (t *Telemetry) Spans(names ...string) []Span {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []Span
	for _, s := range t.spans {
		if len(names) == 0 || slices.Contains(names, s.rec.Name) {
			c := s.rec
			c.Attrs = maps.Clone(c.Attrs)
			out = append(out, c)
		}
	}
	return out
}

// Totals returns the sum of what each metric got, by its name with its labels, such
// as `x_total{status="done"}`. It asks for the gauges now.
func (t *Telemetry) Totals() map[string]int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := maps.Clone(t.totals)
	if out == nil {
		out = map[string]int64{}
	}
	for name, fn := range t.gauges {
		_ = fn(context.Background(), observer{add: func(n int64) { out[name] += n }})
	}
	return out
}

type observer struct {
	metricnoop.Int64Observer
	add func(int64)
}

func (o observer) Observe(n int64, _ ...metric.ObserveOption) { o.add(n) }

func (t *Telemetry) Tracer(string, ...trace.TracerOption) trace.Tracer {
	t.at("tracer")
	return tracer{t: t}
}

type tracer struct {
	tracenoop.Tracer
	t *Telemetry
}

func (tr tracer) Start(ctx context.Context, name string, o ...trace.SpanStartOption) (context.Context, trace.Span) {
	tr.t.at("start")
	if tr.t.Panics == "nil" {
		return nil, nil
	}
	cfg := trace.NewSpanStartConfig(o...)
	s := &memorySpan{t: tr.t, rec: Span{Name: name, Parent: trace.SpanContextFromContext(ctx), Kind: cfg.SpanKind(), Attrs: map[string]any{}}}
	tr.t.mu.Lock()
	defer tr.t.mu.Unlock()
	tr.t.spans = append(tr.t.spans, s)
	id := uint64(len(tr.t.spans))
	c := trace.SpanContextConfig{TraceID: s.rec.Parent.TraceID(), TraceFlags: trace.FlagsSampled, TraceState: s.rec.Parent.TraceState()}
	if !c.TraceID.IsValid() {
		c.TraceID[0], c.TraceID[15] = byte(id>>8)+1, byte(id)
	}
	c.SpanID[0], c.SpanID[6], c.SpanID[7] = 0xee, byte(id>>8), byte(id)
	s.rec.Context = trace.NewSpanContext(c)
	s.set(cfg.Attributes())
	return trace.ContextWithSpan(ctx, s), s
}

type memorySpan struct {
	tracenoop.Span
	t   *Telemetry
	rec Span
}

func (s *memorySpan) set(attrs []attribute.KeyValue) {
	for _, kv := range attrs {
		s.rec.Attrs[string(kv.Key)] = kv.Value.AsInterface()
	}
}

func (s *memorySpan) SpanContext() trace.SpanContext {
	s.t.at("context")
	return s.rec.Context
}

func (s *memorySpan) IsRecording() bool {
	s.t.at("recording")
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	return !s.rec.Ended
}

func (s *memorySpan) SetAttributes(attrs ...attribute.KeyValue) {
	s.t.at("attributes")
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	s.set(attrs)
}

func (s *memorySpan) SetStatus(c codes.Code, description string) {
	s.t.at("status")
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	if c == codes.Error {
		s.rec.Error = description
	}
}

func (s *memorySpan) End(...trace.SpanEndOption) {
	s.t.at("end")
	if s.t.OnEnd != nil {
		s.t.OnEnd(s.rec.Name)
	}
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	if s.rec.Ended {
		panic("the span " + s.rec.Name + " ended twice")
	}
	s.rec.Ended = true
}

func (s *memorySpan) RecordError(error, ...trace.EventOption) {
	panic("the text of an error is not for spans")
}

// Meters is the meter provider.
func (t *Telemetry) Meters() metric.MeterProvider { return meters{t: t} }

type meters struct {
	metricnoop.MeterProvider
	t *Telemetry
}

func (m meters) Meter(string, ...metric.MeterOption) metric.Meter {
	m.t.at("meter")
	return meter{t: m.t}
}

type meter struct {
	metricnoop.Meter
	t *Telemetry
}

func (m meter) Int64Counter(name string, _ ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	m.t.at("instrument")
	return adds{t: m.t, name: name}, nil
}

func (m meter) Int64ObservableUpDownCounter(name string, o ...metric.Int64ObservableUpDownCounterOption) (metric.Int64ObservableUpDownCounter, error) {
	m.t.at("instrument")
	m.t.mu.Lock()
	defer m.t.mu.Unlock()
	if m.t.gauges == nil {
		m.t.gauges = map[string]metric.Int64Callback{}
	}
	// The SDK of OpenTelemetry has no second callback for the same gauge either.
	if m.t.gauges[name] == nil {
		m.t.gauges[name] = metric.NewInt64ObservableUpDownCounterConfig(o...).Callbacks()[0]
	}
	return metricnoop.Int64ObservableUpDownCounter{}, nil
}

type adds struct {
	metricnoop.Int64Counter
	t    *Telemetry
	name string
}

func (a adds) Add(_ context.Context, n int64, o ...metric.AddOption) {
	a.t.at("add")
	key := a.name
	labels := metric.NewAddConfig(o).Attributes()
	if labels.Len() > 0 {
		key += "{" + labels.Encoded(attribute.DefaultEncoder()) + "}"
	}
	a.t.mu.Lock()
	defer a.t.mu.Unlock()
	if a.t.totals == nil {
		a.t.totals = map[string]int64{}
	}
	a.t.totals[key] += n
}

// Remote is the context of a span elsewhere, as a turn or a header has it.
const Remote = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"

// RemoteTrace is its trace.
const RemoteTrace = "0102030405060708090a0b0c0d0e0f10"
