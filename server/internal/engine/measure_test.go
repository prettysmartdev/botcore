package engine_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// shallow is a store that panics when it is asked for the depths, until left is used up.
type shallow struct{ mistaken }

func (s *shallow) Depths(ctx context.Context, most int) (store.Depths, error) {
	s.call("Depths")
	return s.Store.Depths(ctx, most)
}

// A mistake in what is only read for the metrics costs one look, and neither the
// engine nor the metrics from then on.
func TestMistakeInTheMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	metrics, err := telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, log := &shallow{mistaken{in: "Depths"}}, &written{}
	s.left.Store(1)
	r := newRigOn(t, func(o *engine.Options) {
		o.Metrics, o.Logger = metrics, slog.New(slog.NewTextHandler(log, nil))
		o.Tuning = config.Tuned()
		o.Tuning.MetricsInterval = 10 * time.Millisecond
	}, func(st store.Store) store.Store { s.Store = st; return s })
	await.Until(t, "the metrics that come from the database", func() bool {
		var got metricdata.ResourceMetrics
		if err := reader.Collect(r.ctx, &got); err != nil {
			t.Fatal(err)
		}
		for _, scope := range got.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "botcore_store_generation" {
					return true
				}
			}
		}
		return false
	})
	if lines := log.lines(caught); len(lines) != 1 {
		t.Errorf("the log says %q; want one line about the mistake", lines)
	}
}
