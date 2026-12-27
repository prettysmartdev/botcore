package rpc_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"connectrpc.com/connect/v2"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

const (
	callersTrace = "0af7651916cd43dd8448eb211c80319c"
	callersSpan  = "b7ad6b7169203331"
	runnersSpan  = "00f067aa0ba902b7"
)

// traced returns a context for one call with the headers of a trace.
func traced(ctx context.Context, trace, span string) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	if trace != "" {
		info.RequestHeader().Set("traceparent", "00-"+trace+"-"+span+"-01")
		info.RequestHeader().Set("tracestate", "vendor=1")
	}
	return ctx
}

func (s *server) submitTraced(ctx context.Context, t *testing.T, thread, trace string) string {
	t.Helper()
	res, err := s.client.Submit(traced(ctx, trace, callersSpan), &botcorev1.SubmitRequest{ThreadId: thread, Input: said("secret words")})
	if err != nil {
		t.Fatal(err)
	}
	return res.GetTurnId()
}

func (s *server) newThread(t *testing.T) string {
	t.Helper()
	return call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "echo"}}).GetThreadId()
}

// A turn goes from a caller to the runner in one trace, and a child gets another
// one with a link. The metrics count each step once.
func TestTelemetryOfATurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	spans, reader := tracetest.NewSpanRecorder(), sdkmetric.NewManualReader()
	db := dbtest.Open(t)
	s := newServerOn(t, db, config.Config{}, command.AppOptions{
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)),
		MeterProvider:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))})
	caps := &botcorev1.Capabilities{Replay: true, Park: true}
	work := s.work(t, "w", caps)

	turn := s.submitTraced(ctx, t, s.newThread(t), callersTrace)
	a := s.assigned(t, work, caps)
	submit := submits(spans)[0]
	if submit.Name() != "submit" || submit.SpanContext().TraceID().String() != callersTrace || submit.Parent().SpanID().String() != callersSpan {
		t.Errorf("the span %s is in %v below %v", submit.Name(), submit.SpanContext(), submit.Parent())
	}
	for _, kv := range submit.Attributes() {
		if strings.Contains(kv.Value.Emit(), "secret") {
			t.Errorf("the span has %v", kv)
		}
	}
	want := "00-" + callersTrace + "-" + submit.SpanContext().SpanID().String() + "-01"
	if got := a.GetTurn().GetTrace(); a.GetTurn().GetId() != turn || got.GetTraceparent() != want || got.GetTracestate() != "vendor=1" {
		t.Errorf("the runner gets %v; want %s", got, want)
	}

	// The runner starts a child, from a span of its own or without saying so.
	for i, tc := range []struct{ trace, span, link string }{
		{callersTrace, runnersSpan, runnersSpan},
		{"", "", submit.SpanContext().SpanID().String()},
	} {
		if _, err := s.runtime.BeginStep(traced(ctx, tc.trace, tc.span), &botcorev1.BeginStepRequest{Lease: a.GetLease(), TurnId: turn, Key: string(rune('a' + i)),
			Step: &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{Runtime: "echo"}}}); err != nil {
			t.Fatal(err)
		}
		child := s.assigned(t, work, caps)
		first := submits(spans)[1+i]
		if first.Parent().IsValid() || first.SpanContext().TraceID().String() == callersTrace || len(first.Links()) != 1 || first.Links()[0].SpanContext.SpanID().String() != tc.link {
			t.Errorf("the child's span is below %v with the links %v; want one to %s", first.Parent(), first.Links(), tc.link)
		}
		if got := child.GetTurn().GetTrace().GetTraceparent(); !strings.Contains(got, first.SpanContext().SpanID().String()) {
			t.Errorf("the child's runner gets %s, which isn't %v", got, first.SpanContext())
		}
	}

	if _, err := s.runtime.EndTurn(ctx, &botcorev1.EndTurnRequest{Lease: a.GetLease(), TurnId: turn, Status: botcorev1.TurnStatus_TURN_STATUS_DONE}); err != nil {
		t.Fatal(err)
	}
	// One that is cancelled before anybody started it, and a repeat, which is no turn.
	thread := call(t, s.client.CreateThread, &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "nobodys"}}).GetThreadId()
	for range 2 {
		call(t, s.client.Submit, &botcorev1.SubmitRequest{ThreadId: thread, Input: said("x"), Key: "k"})
	}
	call(t, s.client.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_ThreadId{ThreadId: thread}})
	// The engine ends it a little later.
	key, err := db.Store.PageKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The runner gets the identifiers that the metrics have.
	if a.GetTurn().GetTenantId() != model.NewNameIDs(key).Tenant("acme") {
		t.Errorf("the runner gets the tenant %q", a.GetTurn().GetTenantId())
	}
	tenant, echo := "tenant_id="+a.GetTurn().GetTenantId(), "runtime_id="+a.GetTurn().GetRuntimeId()
	cancelled := "botcore_turns_ended_total runtime_id=other,status=cancelled," + tenant
	count := counted(t, reader)
	await.Until(t, "the cancelled turn to be counted", func() bool {
		count = counted(t, reader)
		return count[cancelled] > 0
	})
	for series, n := range map[string]int64{
		cancelled: 1,
		"botcore_turns_submitted_total origin=api," + tenant:           2,
		"botcore_turns_submitted_total origin=child," + tenant:         2,
		"botcore_turns_started_total " + echo + "," + tenant:           3,
		"botcore_turn_queue_seconds " + echo + "," + tenant:            3,
		"botcore_turns_ended_total " + echo + ",status=done," + tenant: 1,
	} {
		if count[series] != n {
			t.Errorf("%s is %d; want %d (all are %v)", series, count[series], n, count)
		}
	}
}

// submits are the first spans of turns.
func submits(spans *tracetest.SpanRecorder) (out []sdktrace.ReadOnlySpan) {
	for _, s := range spans.Ended() {
		if s.Name() == "submit" {
			out = append(out, s)
		}
	}
	return out
}

// counted has the value of each series, and for times how many there were.
func counted(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var got metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	count := map[string]int64{}
	for _, m := range got.ScopeMetrics[0].Metrics {
		switch d := m.Data.(type) {
		case metricdata.Sum[int64]:
			for _, p := range d.DataPoints {
				count[m.Name+" "+p.Attributes.Encoded(attribute.DefaultEncoder())] = p.Value
			}
		case metricdata.Histogram[float64]:
			for _, p := range d.DataPoints {
				count[m.Name+" "+p.Attributes.Encoded(attribute.DefaultEncoder())] = int64(p.Count)
				if p.Sum < 0 || p.Sum > 60 {
					t.Errorf("the turns waited for %v seconds", p.Sum)
				}
			}
		}
	}
	return count
}

// Without a tracer, the caller's trace still gets to the runner. A header that is
// wrong, or none, is no reason to refuse a call, and none decides who gets in.
func TestTraceWithoutATracer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := newServer(t, config.Config{}, command.AppOptions{})
	caps := &botcorev1.Capabilities{Replay: true, Park: true}
	work := s.work(t, "w", caps)
	for trace, want := range map[string]string{callersTrace: "00-" + callersTrace + "-" + callersSpan + "-01", "": "", "nonsense": ""} {
		s.submitTraced(ctx, t, s.newThread(t), trace)
		turn := s.assigned(t, work, caps).GetTurn()
		if got := turn.GetTrace(); got.GetTraceparent() != want || want == "" && got != nil {
			t.Errorf("with %q the runner gets %v; want %q", trace, got, want)
		}
		// The identifiers are there also if botcore itself has no use for them.
		tenants := call(t, s.client.ListTenants, &botcorev1.ListTenantsRequest{Ids: []string{turn.GetTenantId()}}).GetTenants()
		runtimes := call(t, s.client.ListRuntimes, &botcorev1.ListRuntimesRequest{Ids: []string{turn.GetRuntimeId()}}).GetRuntimes()
		if len(tenants) != 1 || tenants[0].GetName() != "acme" || len(runtimes) != 1 || runtimes[0].GetName() != "echo" {
			t.Errorf("the identifiers %q and %q are of %v and %v", turn.GetTenantId(), turn.GetRuntimeId(), tenants, runtimes)
		}
	}
	req, err := http.NewRequestWithContext(ctx, "POST", s.url+"/botcore.v1.ClientService/Submit", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(rpc.VersionHeader, command.ProtocolVersion)
	req.Header.Set("traceparent", "00-"+callersTrace+"-"+callersSpan+"-01")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("with a trace and no token: %s", res.Status)
	}
}
