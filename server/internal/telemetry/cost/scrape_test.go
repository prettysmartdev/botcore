package cost

import (
	"fmt"
	"hash/fnv"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/otlptranslator"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// sameNames gives identifiers as long as the real ones.
type sameNames struct{}

func (sameNames) Tenant(name string) string  { return hide("t_", name) }
func (sameNames) Runtime(name string) string { return hide("r_", name) }
func (sameNames) Runner(name string) string  { return hide("rn_", name) }

func hide(prefix, name string) string {
	h := fnv.New64a()
	h.Write([]byte(name))
	return fmt.Sprintf("%s%x", prefix, h.Sum64())
}

// BenchmarkScrape is what one GET of /metrics takes, and how large the page is, after
// so many tenants have had turns. With 5000, every metric with a tenant has the 2000
// series that it may have:
//
//	go test ./internal/telemetry/cost -run '^$' -bench Scrape
func BenchmarkScrape(b *testing.B) {
	for _, tenants := range []int{1, 100, 5000} {
		b.Run(fmt.Sprint("Tenants=", tenants), func(b *testing.B) {
			registry := prometheus.NewRegistry()
			// As cmd/botcore has it.
			reader, err := otelprometheus.New(otelprometheus.WithRegisterer(registry), otelprometheus.WithoutScopeInfo(),
				otelprometheus.WithTranslationStrategy(otlptranslator.UnderscoreEscapingWithoutSuffixes))
			if err != nil {
				b.Fatal(err)
			}
			m, err := telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), true, sameNames{})
			if err != nil {
				b.Fatal(err)
			}
			var database telemetry.Database
			ctx := b.Context()
			for i := range tenants {
				tenant := fmt.Sprint("tenant-", i)
				m.TurnSubmitted(ctx, tenant, telemetry.OriginAPI)
				m.TurnStarted(ctx, tenant, "r")
				m.TurnQueued(ctx, tenant, "r", time.Second)
				m.TurnEnded(ctx, tenant, "r", "done")
				m.TurnRan(ctx, tenant, "r", time.Second)
				m.TurnLost(ctx, tenant, "r", telemetry.LostTakenOver)
				if i < m.MostTenants(ctx) {
					for _, status := range []string{"queued", "running", "parked"} {
						database.Unfinished = append(database.Unfinished, telemetry.TenantTurns{Tenant: tenant, Status: status, Turns: 1})
					}
					database.Ready = append(database.Ready, telemetry.TenantAge{Tenant: tenant, Age: time.Second})
				}
			}
			stop, err := m.Observe(func() telemetry.Instance { return telemetry.Instance{} }, func() *telemetry.Database { return &database })
			if err != nil {
				b.Fatal(err)
			}
			defer stop()
			page := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
			size := 0
			for b.Loop() {
				w := httptest.NewRecorder()
				page.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
				n, _ := io.Copy(io.Discard, w.Body)
				size = int(n)
			}
			packed := httptest.NewRecorder()
			asked := httptest.NewRequest("GET", "/metrics", nil)
			asked.Header.Set("Accept-Encoding", "gzip")
			page.ServeHTTP(packed, asked)
			b.ReportMetric(float64(size), "page-bytes")
			b.ReportMetric(float64(packed.Body.Len()), "gzip-bytes")
		})
	}
}
