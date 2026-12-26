package inbox

import (
	"slices"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// A move that fails by a mistake has a span too, which says that it failed.
func TestSpanOfAMistake(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	f := &fake{rows: map[string]int{"a": 1}, wrong: map[string]bool{"a": true}}
	b := build(t, f, Options{Tracer: telemetry.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), 1, nil)})
	for range 2 {
		if _, err := b.Look(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(leftOut.First)
	}
	var got []string
	for _, s := range spans.Ended() {
		for _, a := range s.Attributes() {
			if s.Name() == telemetry.SpanInboxMove && a.Key == "botcore.outcome" {
				got = append(got, a.Value.AsString())
			}
		}
	}
	if want := []string{"failed", "moved"}; !slices.Equal(got, want) {
		t.Errorf("the spans say %q; want %q", got, want)
	}
}
