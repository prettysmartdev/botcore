package telemetry_test

import (
	"bytes"
	"context"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

// The rules for names and labels, for every metric that there is.
func TestInstruments(t *testing.T) {
	all := telemetry.Instruments()
	if len(all) == 0 {
		t.Fatal("there are none")
	}
	labels := []string{telemetry.LabelTenant, telemetry.LabelRuntime, telemetry.LabelStatus, telemetry.LabelOrigin, telemetry.LabelPool, telemetry.LabelState,
		telemetry.LabelOutcome, telemetry.LabelKind, telemetry.LabelEffect, telemetry.LabelReason, telemetry.LabelLimit, telemetry.LabelCause, telemetry.LabelOwner}
	seen := map[string]bool{}
	for _, i := range all {
		if seen[i.Name] {
			t.Errorf("%s is there twice", i.Name)
		}
		seen[i.Name] = true
		if !regexp.MustCompile(`^botcore_[a-z]+(_[a-z]+)*$`).MatchString(i.Name) {
			t.Errorf("%s is no name for a metric of botcore's", i.Name)
		}
		if (i.Kind == telemetry.Counter) != strings.HasSuffix(i.Name, "_total") {
			t.Errorf("%s is a %s; counters end in _total, and nothing else does", i.Name, i.Kind)
		}
		bare := strings.TrimSuffix(i.Name, "_total")
		if (i.Unit == "s") != strings.HasSuffix(bare, "_seconds") || (i.Unit == "By") != strings.HasSuffix(bare, "_bytes") || i.Unit == "" {
			t.Errorf("%s has the unit %q", i.Name, i.Unit)
		}
		if !strings.HasSuffix(i.Help, ".") {
			t.Errorf("the help of %s is %q; want a sentence", i.Name, i.Help)
		}
		for _, l := range i.Labels {
			if !slices.Contains(labels, l) {
				t.Errorf("%s has the label %q, which this test doesn't know; it must never be an id", i.Name, l)
			}
		}
	}
}

// Every metric has exactly the labels that its definition says, with a tenant or
// without.
func TestLabels(t *testing.T) {
	for _, tenants := range []bool{true, false} {
		reader := sdkmetric.NewManualReader()
		m, err := telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), tenants, hidden{})
		if err != nil {
			t.Fatal(err)
		}
		// Each method, so that none is left out.
		v, ctx := reflect.ValueOf(m), reflect.ValueOf(t.Context())
		for i := range v.NumMethod() {
			call := v.Type().Method(i)
			if call.Name == "ObservePools" {
				if _, err := m.ObservePools(func() []telemetry.Pool {
					return []telemetry.Pool{{Name: "main", InUse: 1, Waits: 2, Waited: time.Second}}
				}); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if call.Name == "ObserveSchema" {
				if _, err := m.ObserveSchema(func() bool { return true }); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if call.Name == "Observe" {
				if _, err := m.Observe(everything()); err != nil {
					t.Fatal(err)
				}
				continue
			}
			args := []reflect.Value{v, ctx}
			for n := 2; n < call.Type.NumIn(); n++ {
				args = append(args, reflect.Zero(call.Type.In(n)))
			}
			call.Func.Call(args)
		}
		var got metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &got); err != nil {
			t.Fatal(err)
		}
		found := map[string][]string{}
		for _, m := range got.ScopeMetrics[0].Metrics {
			found[m.Name] = keys(t, m.Data)
		}
		for _, i := range telemetry.Instruments() {
			want := slices.Clone(i.Labels)
			if !tenants {
				want = slices.DeleteFunc(want, func(l string) bool { return l == telemetry.LabelTenant })
			}
			slices.Sort(want)
			if !slices.Equal(found[i.Name], want) {
				t.Errorf("%s has the labels %v; want %v", i.Name, found[i.Name], want)
			}
		}
	}
}

// keys are the labels of the first series.
func keys(t *testing.T, data metricdata.Aggregation) (out []string) {
	t.Helper()
	for _, kv := range attributeSets(t, data)[0].ToSlice() {
		out = append(out, string(kv.Key))
	}
	return out
}

// attributeSets are the labels of each series.
func attributeSets(t *testing.T, data metricdata.Aggregation) (out []attribute.Set) {
	t.Helper()
	switch d := data.(type) {
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			out = append(out, p.Attributes)
		}
	case metricdata.Sum[float64]:
		for _, p := range d.DataPoints {
			out = append(out, p.Attributes)
		}
	case metricdata.Gauge[int64]:
		for _, p := range d.DataPoints {
			out = append(out, p.Attributes)
		}
	case metricdata.Gauge[float64]:
		for _, p := range d.DataPoints {
			out = append(out, p.Attributes)
		}
	case metricdata.Histogram[float64]:
		for _, p := range d.DataPoints {
			out = append(out, p.Attributes)
		}
	default:
		t.Fatalf("this test doesn't know %T", data)
	}
	return out
}

func recorded(background float64) (*telemetry.Tracer, *tracetest.SpanRecorder) {
	spans := tracetest.NewSpanRecorder()
	return telemetry.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), background, hidden{}), spans
}

// everything is what Observe reads, with something of all that there is.
func everything() (func() telemetry.Instance, func() *telemetry.Database) {
	one, second := 1, time.Second
	return func() telemetry.Instance { return telemetry.Instance{Runners: 1, Slots: 1, SlotsInUse: &one} }, func() *telemetry.Database {
		return &telemetry.Database{Unfinished: []telemetry.TenantTurns{{Tenant: "acme", Status: "queued", Turns: 1}},
			Ready: []telemetry.TenantAge{{Tenant: "acme", Age: second}}, Runtimes: []telemetry.RuntimeLoad{{Runtime: "r", Ready: 1, Oldest: second, Running: 1}}, FeedHeld: &second}
	}
}

// Off means that nothing happens and nothing is allocated.
func TestOff(t *testing.T) {
	m, err := telemetry.NewMetrics(nil, true, nil)
	if m != nil || err != nil {
		t.Fatalf("metrics without a provider: %v, %v", m, err)
	}
	tr := telemetry.NewTracer(nil, 1, nil)
	if tr != nil {
		t.Fatal("there is a tracer without a provider")
	}
	ctx, now := t.Context(), time.Now()
	if n := testing.AllocsPerRun(100, func() {
		m.TurnSubmitted(ctx, "acme", telemetry.OriginAPI)
		m.TurnStarted(ctx, "acme", "r")
		m.TurnQueued(ctx, "acme", "r", time.Second)
		m.TurnEnded(ctx, "acme", "r", "done")
		m.TurnRan(ctx, "acme", "r", time.Second)
		m.TurnLost(ctx, "acme", "r", telemetry.LostFailed)
		m.StepBegun(ctx, "r", "pure")
		m.StepEnded(ctx, "r", "step", "pure", "done")
		m.Renewal(ctx, telemetry.Renewed)
		m.Delivered(ctx, time.Second)
		m.FeedRead(ctx, telemetry.ReadShared)
		m.InboxMoved(ctx, "api", telemetry.MoveQueued)
		m.Transaction(ctx, time.Second)
		m.LockWait(ctx, time.Second)
		in, s := tr.Submit(ctx, telemetry.Attrs{Thread: "t"})
		in, _ = tr.SubmitChild(in, telemetry.Attrs{Thread: "t"})
		in, _ = tr.Background(in, "work", telemetry.Attrs{})
		in, _ = tr.Start(in, "more", telemetry.Attrs{Attempt: 1})
		tr.Record(in, "past", now, now, telemetry.Attrs{})
		s.Set(telemetry.Attrs{Turn: "x"})
		s.Event("e", telemetry.Attrs{})
		s.Fail("busy")
		s.End()
		s = tr.Since(tr.Now(), parent, "write", telemetry.Attrs{Turn: "x"}, telemetry.SpanOf(in), s.Context())
		s.Link(parent)
		s.End()
		if tr.Traces(parent) || !tr.Now().IsZero() || s.Recording() {
			t.Error("it is on")
		}
		if telemetry.Stored(in) != "" || telemetry.Resume(ctx, "") != ctx {
			t.Error("there is a span")
		}
	}); n != 0 {
		t.Errorf("%v allocations", n)
	}
	stop, err := m.ObservePools(nil)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if stop, err = m.Observe(nil, nil); err != nil {
		t.Fatal(err)
	}
	stop()
}

func TestStored(t *testing.T) {
	headers := func(parents []string, states ...string) http.Header {
		h := http.Header{}
		for _, p := range parents {
			h.Add("traceparent", p)
		}
		for _, s := range states {
			h.Add("tracestate", s)
		}
		return h
	}
	for _, tc := range []struct {
		what string
		h    http.Header
		want string
	}{
		{"both", headers([]string{parent}, "a=1,b=2"), parent + " a=1,b=2"},
		{"a state in two headers", headers([]string{parent}, "a=1", "b=2"), parent + " a=1,b=2"},
		{"no state", headers([]string{parent}), parent},
		{"a state that is wrong", headers([]string{parent}, "=;="), parent},
		{"a long state", headers([]string{parent}, "a="+strings.Repeat("x", 250)+",b="+strings.Repeat("x", 250)+",c="+strings.Repeat("x", 250)), parent},
		{"not sampled", headers([]string{strings.TrimSuffix(parent, "1") + "0"}), strings.TrimSuffix(parent, "1") + "0"},
		{"nothing", headers(nil), ""},
		{"only a state", headers(nil, "a=1"), ""},
		{"two parents", headers([]string{parent, parent}), ""},
		{"garbage", headers([]string{"; DROP TABLE turns"}), ""},
		{"zeros", headers([]string{"00-00000000000000000000000000000000-0000000000000000-01"}), ""},
		{"far too long", headers([]string{parent + strings.Repeat("0", 60000)}), ""},
	} {
		got := telemetry.Stored(telemetry.FromHeaders(t.Context(), tc.h))
		if got != tc.want {
			t.Errorf("%s: stored %q; want %q", tc.what, got, tc.want)
		}
		again := telemetry.Stored(telemetry.Resume(t.Context(), got))
		p, s := telemetry.Split(got)
		if again != got || strings.TrimSpace(p+" "+s) != got {
			t.Errorf("%s: %q comes back as %q, and split as %q and %q", tc.what, got, again, p, s)
		}
	}
	for _, bad := range []string{"x", " ", parent + "x", "a b c"} {
		if got := telemetry.Stored(telemetry.Resume(t.Context(), bad)); got != "" {
			t.Errorf("%q is taken for %q", bad, got)
		}
	}

	// A context that has a span keeps it from headers, and not from what is stored.
	other := strings.Replace(parent, "b7ad", "c8be", 1)
	ctx := telemetry.Resume(t.Context(), other)
	if got := telemetry.Stored(telemetry.FromHeaders(ctx, headers([]string{parent}))); got != other {
		t.Errorf("the headers replace the span: %q", got)
	}
	if got := telemetry.Stored(telemetry.Resume(ctx, parent)); got != parent {
		t.Errorf("the span is still %q", got)
	}
	if got := telemetry.Stored(telemetry.Resume(ctx, "")); got != "" {
		t.Errorf("a turn without a trace is in %q", got)
	}
}

func TestSpans(t *testing.T) {
	tr, spans := recorded(0)
	caller := telemetry.Resume(t.Context(), parent)

	// The first span of a turn is the caller's child, or begins a trace.
	ctx, s := tr.Submit(caller, telemetry.Attrs{Thread: "th", InputBytes: 5})
	s.Event("something", telemetry.Attrs{Attempt: 2})
	s.Fail("busy")
	s.End()
	_, s = tr.Submit(t.Context(), telemetry.Attrs{})
	s.End()
	// A child's is in another trace, with a link.
	_, s = tr.SubmitChild(caller, telemetry.Attrs{})
	s.End()
	// Later, somewhere else.
	at := time.Now()
	later := telemetry.Resume(context.Background(), telemetry.Stored(ctx))
	tr.Record(later, "past", at.Add(-time.Minute), at, telemetry.Attrs{})

	got := spans.Ended()
	if len(got) != 4 {
		t.Fatalf("%d spans", len(got))
	}
	from := trace.SpanContextFromContext(caller)
	if got[0].Parent().SpanID() != from.SpanID() || got[0].SpanContext().TraceID() != from.TraceID() {
		t.Error("the span of a submit isn't below the caller's")
	}
	if as := got[0].Attributes(); len(as) != 3 || got[0].Status().Description != "busy" || len(got[0].Events()) != 1 {
		t.Errorf("it has %v, %v and %v", as, got[0].Status(), got[0].Events())
	}
	if got[1].Parent().IsValid() {
		t.Error("without a caller's, it has a parent")
	}
	if got[2].Parent().IsValid() || got[2].SpanContext().TraceID() == from.TraceID() || len(got[2].Links()) != 1 || got[2].Links()[0].SpanContext.SpanID() != from.SpanID() {
		t.Errorf("a child's span has the parent %v and the links %v", got[2].Parent(), got[2].Links())
	}
	if got[3].Parent().SpanID() != got[0].SpanContext().SpanID() || got[3].EndTime().Sub(got[3].StartTime()) != time.Minute {
		t.Error("a span that was over isn't where and as long as it was")
	}
	// Without a span to belong to, there is none.
	if ctx, _ := tr.Start(t.Context(), "alone", telemetry.Attrs{}); telemetry.Stored(ctx) != "" {
		t.Error("a span began a trace by itself")
	}
	tr.Record(t.Context(), "alone", at, at, telemetry.Attrs{})
	if n := len(spans.Started()); n != 4 {
		t.Errorf("%d spans", n)
	}
}

// The span of a write is below the turn's first one, and links to the call's.
func TestSince(t *testing.T) {
	tr, spans := recorded(0)
	other := strings.Replace(parent, "b7ad", "c8be", 1)
	from, call := time.Now().Add(-time.Second), telemetry.SpanOf(telemetry.Resume(t.Context(), other))
	s := tr.Since(from, parent+" a=1", "write", telemetry.Attrs{Error: "failed"}, call, telemetry.SpanOf(t.Context()))
	s.Link(other)
	s.End()
	tr.Since(from, parent, "write", telemetry.Attrs{}, telemetry.SpanOf(telemetry.Resume(t.Context(), parent))).End()
	got := spans.Ended()
	if len(got) != 2 {
		t.Fatalf("%d spans", len(got))
	}
	for i, links := range []int{2, 0} { // a link to the parent would say nothing
		if p := got[i].Parent(); !strings.Contains(parent, p.TraceID().String()+"-"+p.SpanID().String()) || !got[i].StartTime().Equal(from) || len(got[i].Links()) != links {
			t.Errorf("a span is below %v with the links %v, and began at %v", p, got[i].Links(), got[i].StartTime())
		}
	}
	if s := got[0].Status(); s.Description != "failed" {
		t.Errorf("its status is %v", s)
	}
	// One decision for the whole trace, and no spans for a turn that has none.
	off := strings.TrimSuffix(parent, "1") + "0"
	for stored, want := range map[string]bool{parent: true, parent + " a=1": true, off: false, off + " a=1": false, "": false, "x": false, parent[:54]: false} {
		if tr.Traces(stored) != want {
			t.Errorf("%q is traced: %v", stored, !want)
		}
		if n := testing.AllocsPerRun(100, func() { tr.Since(from, stored, "write", telemetry.Attrs{}, call).End() }); !want && n != 0 {
			t.Errorf("%q costs %v allocations", stored, n)
		}
	}
}

func TestBackground(t *testing.T) {
	for _, tc := range []struct{ ratio, least, most float64 }{{0, 0, 0}, {1, 1, 1}, {0.5, 0.4, 0.6}} {
		tr, spans := recorded(tc.ratio)
		const n = 2000
		for range n {
			// What goes on in a call is no part of the call's trace either way.
			ctx, s := tr.Background(telemetry.Resume(t.Context(), parent), "sweep", telemetry.Attrs{})
			_, below := tr.Start(ctx, "below", telemetry.Attrs{})
			below.End()
			s.End()
		}
		all := spans.Ended()
		if share := float64(len(all)) / (2 * n); share < tc.least || share > tc.most {
			t.Errorf("with %v, %v of the work has spans", tc.ratio, share)
		}
		for _, s := range all {
			if strings.Contains(parent, s.SpanContext().TraceID().String()) {
				t.Fatal("a span is in the caller's trace")
			}
		}
	}
}

// Every field of Attrs gets out, and under a key of its own.
func TestAttrs(t *testing.T) {
	var a telemetry.Attrs
	v := reflect.ValueOf(&a).Elem()
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() == reflect.String {
			f.SetString("x")
		} else {
			f.SetInt(1)
		}
	}
	tr, spans := recorded(0)
	_, s := tr.Submit(t.Context(), a)
	s.End()
	seen := map[attribute.Key]bool{}
	for _, kv := range spans.Ended()[0].Attributes() {
		seen[kv.Key] = true
	}
	if len(seen) != v.NumField() || len(telemetry.AttrKeys()) != v.NumField() {
		t.Errorf("%d fields have the keys %v", v.NumField(), seen)
	}
	for _, k := range telemetry.AttrKeys() {
		if !seen[attribute.Key(k)] {
			t.Errorf("no field has the key %s", k)
		}
	}
}

// A span has identifiers in the place of names, whatever is in those. One whose
// names nobody can hide has none of them, and an empty name is none.
func TestAttrsOfOddNames(t *testing.T) {
	odd := telemetry.Attrs{Tenant: "a\x1b[2Jb\nc", Runtime: strings.Repeat("é", 300) + "\x00", Runner: "Jane's laptop"}
	for _, tc := range []struct {
		ids  telemetry.IDs
		a    telemetry.Attrs
		want map[string]string
	}{
		{hidden{}, odd, map[string]string{"botcore.tenant.id": hidden{}.Tenant(odd.Tenant), "botcore.runtime.id": hidden{}.Runtime(odd.Runtime),
			"botcore.runner.id": hidden{}.Runner(odd.Runner)}},
		{hidden{}, telemetry.Attrs{}, map[string]string{}},
		{nil, odd, map[string]string{}},
	} {
		spans := tracetest.NewSpanRecorder()
		tr := telemetry.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), 1, tc.ids)
		_, submit := tr.Submit(t.Context(), tc.a)
		_, late := tr.Background(t.Context(), "work", telemetry.Attrs{})
		late.Set(tc.a)
		_, event := tr.Background(t.Context(), "work", telemetry.Attrs{})
		event.Event("something", tc.a)
		since := tr.Since(tr.Now(), parent, "write", tc.a)
		for _, s := range []telemetry.Span{submit, late, event, since} {
			s.End()
		}
		for i, s := range spans.Ended() {
			attrs := s.Attributes()
			if i == 2 {
				attrs = s.Events()[0].Attributes
			}
			got := map[string]string{}
			for _, kv := range attrs {
				got[string(kv.Key)] = kv.Value.AsString()
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("%s has %q; want %q", s.Name(), got, tc.want)
			}
		}
	}
}

func TestLogHandler(t *testing.T) {
	var out bytes.Buffer
	// It is added once, however often somebody asks for it.
	log := slog.New(telemetry.LogHandler(slog.New(telemetry.LogHandler(slog.NewTextHandler(&out, nil))).With("a", 1).Handler()))
	log.InfoContext(telemetry.Resume(t.Context(), parent), "one")
	if want := "trace_id=0af7651916cd43dd8448eb211c80319c span_id=b7ad6b7169203331"; !strings.Contains(out.String(), want) || !strings.Contains(out.String(), "a=1") || strings.Count(out.String(), "trace_id") != 1 {
		t.Errorf("the line is %s", &out)
	}
	out.Reset()
	log.InfoContext(t.Context(), "two")
	if strings.Contains(out.String(), "trace_id") {
		t.Errorf("the line is %s", &out)
	}
}

// A group of the logger's doesn't get the ids of the trace, which are looked for by name.
func TestLogHandlerWithGroups(t *testing.T) {
	var out bytes.Buffer
	plain := slog.New(telemetry.LogHandler(slog.NewJSONHandler(&out, &slog.HandlerOptions{ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}})))
	app := plain.With("a", 1).WithGroup("app")
	deep := app.With("b", 2).WithGroup("deep").With("c", 3)
	_ = app.With("not", "there") // another logger, which must not change those above
	const ids = `"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331"`
	for want, log := range map[string]*slog.Logger{
		`{"level":"INFO","msg":"m","n":4,` + ids + `}`:                                    plain,
		`{"level":"INFO","msg":"m","a":1,` + ids + `,"app":{"n":4}}`:                      app,
		`{"level":"INFO","msg":"m","a":1,` + ids + `,"app":{"b":2,"deep":{"c":3,"n":4}}}`: deep,
	} {
		out.Reset()
		log.InfoContext(telemetry.Resume(t.Context(), parent), "m", "n", 4)
		if got := strings.TrimSpace(out.String()); got != want {
			t.Errorf("the line is\n%s; want\n%s", got, want)
		}
		out.Reset()
		log.InfoContext(t.Context(), "m", "n", 4)
		if got, want := strings.TrimSpace(out.String()), strings.NewReplacer(","+ids, "", ids+",", "").Replace(want); got != want {
			t.Errorf("without a span, the line is\n%s; want\n%s", got, want)
		}
	}
}

// The names that the documentation has are those that there are.
func TestSpanNames(t *testing.T) {
	names := telemetry.SpanNames()
	if !slices.Contains(names, telemetry.SpanSubmit) || len(slices.Compact(slices.Sorted(slices.Values(names)))) != len(names) {
		t.Errorf("the names are %v", names)
	}
}
