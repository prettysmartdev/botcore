package telemetry_test

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/prettysmartdev/botcore/conformance/runners/go/script"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The SDK's own tests have a stand-in for the SDK of OpenTelemetry. This is about what
// the real one does with a gauge that it is told of more than once: runners start
// before the program sets the global provider and after, and one has it as its own.
func TestThreadsOfAllRunners(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	start := func(slots int, meters metric.MeterProvider) (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		called, done := make(chan struct{}, 100), make(chan struct{})
		// It never answers.
		botcore := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { called <- struct{}{}; <-r.Context().Done() })
		go func() {
			defer close(done)
			if err := runtime.Run(ctx, runtime.Config{Handler: botcore, MaxThreads: slots, MeterProvider: meters,
				Runtimes: []runtime.Runtime{&script.Runtime{ID: "script"}}}); err != nil {
				t.Error(err)
			}
		}()
		<-called
		return func() { cancel(); <-done }
	}
	max := func() (n int64) {
		var got metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &got); err != nil {
			t.Fatal(err)
		}
		for _, scope := range got.ScopeMetrics {
			for _, m := range scope.Metrics {
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "botcore_sdk_threads_max" {
					for _, p := range sum.DataPoints {
						n += p.Value
					}
				}
			}
		}
		return n
	}
	stops := []func(){start(3, nil), start(2, provider)}
	if n := max(); n != 2 {
		t.Errorf("before the provider is set there are %d slots, want 2", n)
	}
	otel.SetMeterProvider(provider)
	if n := max(); n != 5 {
		t.Errorf("once it is set there are %d slots, want 5", n)
	}
	stops = append(stops, start(5, nil), start(7, provider))
	if n := max(); n != 17 {
		t.Errorf("of four runners there are %d slots, want 17", n)
	}
	for _, stop := range stops {
		stop()
	}
	if n := max(); n != 0 {
		t.Errorf("after the end there are %d slots", n)
	}
}
