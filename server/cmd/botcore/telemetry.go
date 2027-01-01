package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// telemetry is where the binary's spans and metrics go. Whatever is nil is off.
type telemetry struct {
	tracer  trace.TracerProvider
	meter   metric.MeterProvider
	metrics http.Handler // of /metrics

	stops []func(context.Context) error
}

const (
	// scrapes is how many calls of /metrics are answered at once. One counts until its
	// page is written, and the server bounds the time for that.
	scrapes = 4
	// complainEvery is the least time between two lines in the log about a collector
	// that is away.
	complainEvery = time.Minute
	// finishWithin is how long the collector may take for what is left at the end.
	finishWithin = 2 * time.Second
)

// newTelemetry goes by the OTEL_ variables that every program with OpenTelemetry
// has. Here it is decided whether something is exported, and the exporters read the
// rest from the environment themselves: the endpoint, headers, certificates,
// timeouts, the sampler, and the sizes of the batches. The metrics are there for
// /metrics too, which needs none of the variables.
//
// Spans wait in a queue with a limit, and are dropped when it is full. So a collector
// that is slow or away costs some memory, and nothing waits for it.
func newTelemetry(ctx context.Context, getenv func(string) string, version string, log *slog.Logger) (*telemetry, error) {
	t := &telemetry{}
	if strings.EqualFold(strings.TrimSpace(getenv("OTEL_SDK_DISABLED")), "true") {
		return t, nil
	}
	spans, err := exports(getenv, "TRACES")
	if err != nil {
		return nil, err
	}
	pushed, err := exports(getenv, "METRICS")
	if err != nil {
		return nil, err
	}
	// Both are one for the whole process, which is this binary's.
	otel.SetErrorHandler(&complaints{log: log})
	otel.SetLogger(logr.FromSlogHandler(warnings{log.Handler()}))

	// What the variables say about the service comes last, and wins.
	about, err := resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(
		attribute.String("service.name", "botcore"),
		attribute.String("service.version", version),
		attribute.String("service.instance.id", rand.Text()),
	), resource.WithFromEnv())
	if err != nil {
		return nil, command.Invalid(fmt.Errorf("OTEL_RESOURCE_ATTRIBUTES can't be read: %w", err))
	}

	made := false
	defer func() {
		if !made { // nothing was recorded yet, so there is nothing to wait for
			over, cancel := context.WithCancel(ctx)
			cancel()
			t.finish(over)
		}
	}()
	registry := prometheus.NewRegistry()
	scraped, err := otelprometheus.New(otelprometheus.WithRegisterer(registry), otelprometheus.WithoutScopeInfo(),
		// Whoever gets there needs no token, and the variables can say anything about the
		// service. The collector gets it.
		otelprometheus.WithoutTargetInfo(),
		// The names have their units already, so they are the same everywhere.
		otelprometheus.WithTranslationStrategy(otlptranslator.UnderscoreEscapingWithoutSuffixes))
	if err != nil {
		return nil, err
	}
	options := []sdkmetric.Option{sdkmetric.WithResource(about), sdkmetric.WithReader(scraped)}
	if pushed {
		to, err := otlpmetrichttp.New(ctx)
		if err != nil {
			return nil, err
		}
		options = append(options, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(to)))
	}
	meter := sdkmetric.NewMeterProvider(options...)
	t.meter, t.stops = meter, append(t.stops, meter.Shutdown)
	// The page goes out while it is made, so its place counts until it is written. The
	// server bounds the time for that. What a scrape reads is in memory, so nothing there
	// needs a timeout. The handler has no ErrorLog, which would
	// have a line for each caller that goes away.
	gather := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
		found, err := registry.Gather()
		if err != nil {
			log.Warn("some metrics can't be read", "err", err)
		}
		return found, err
	})
	t.metrics = promhttp.HandlerFor(gather, promhttp.HandlerOpts{MaxRequestsInFlight: scrapes})
	if spans {
		to, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, err
		}
		tracer := sdktrace.NewTracerProvider(sdktrace.WithResource(about), sdktrace.WithBatcher(to))
		t.tracer, t.stops = tracer, append(t.stops, tracer.Shutdown)
	}
	made = true
	return t, nil
}

// finish sends what is left, for as long as ctx lets it and for a short time at most.
func (t *telemetry) finish(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, finishWithin)
	defer cancel()
	var wg sync.WaitGroup
	for _, stop := range t.stops {
		wg.Go(func() {
			if err := stop(ctx); err != nil {
				otel.Handle(err)
			}
		})
	}
	wg.Wait()
}

// exports says whether a signal, TRACES or METRICS, goes to a collector. That needs
// an address. What botcore can't do is an error, because nobody would notice that
// nothing arrives.
func exports(getenv func(string) string, signal string) (bool, error) {
	// first is a variable for the signal, or else the one for all.
	first := func(name string) (which, value string) {
		for _, which := range []string{"OTEL_EXPORTER_OTLP_" + signal + "_" + name, "OTEL_EXPORTER_OTLP_" + name} {
			if v := strings.TrimSpace(getenv(which)); v != "" {
				return which, v
			}
		}
		return "", ""
	}
	which := "OTEL_" + signal + "_EXPORTER"
	known := []string{"otlp", "none"}
	if signal == "METRICS" {
		known = append(known, "prometheus") // which is always there
	}
	otlp := false
	names := strings.TrimSpace(getenv(which))
	for _, name := range strings.Split(names, ",") {
		if name = strings.TrimSpace(name); name != "" && !slices.Contains(known, name) {
			return false, command.Invalid(fmt.Errorf("%s is %q, and botcore knows only %s", which, name, strings.Join(known, ", ")))
		}
		otlp = otlp || name == "otlp"
	}
	from, endpoint := first("ENDPOINT")
	if endpoint == "" || names != "" && !otlp {
		return false, nil
	}
	if u, err := url.Parse(endpoint); err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		// Not what it is: it can have a password.
		return false, command.Invalid(fmt.Errorf("%s must be a URL such as http://localhost:4318", from))
	}
	if from, protocol := first("PROTOCOL"); protocol != "" && protocol != "http/protobuf" {
		return false, command.Invalid(fmt.Errorf("%s is %q, and botcore sends only http/protobuf; set it to that, or remove it, and use the collector's port for HTTP, which is usually 4318",
			from, protocol))
	}
	return true, nil
}

// warnings leaves out what OpenTelemetry's own code says of its work at the debug level,
// which "botcore dev" logs. What it warns of is one level above that.
type warnings struct{ slog.Handler }

func (h warnings) Enabled(ctx context.Context, l slog.Level) bool {
	return l > slog.LevelDebug && h.Handler.Enabled(ctx, l)
}

func (h warnings) WithAttrs(as []slog.Attr) slog.Handler { return warnings{h.Handler.WithAttrs(as)} }
func (h warnings) WithGroup(name string) slog.Handler    { return warnings{h.Handler.WithGroup(name)} }

// complaints logs what goes wrong with the export, but not each time.
type complaints struct {
	log *slog.Logger

	mu    sync.Mutex
	last  time.Time
	quiet int // how many were left out since
}

// Handle implements otel.ErrorHandler.
func (c *complaints) Handle(err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.last.IsZero() && time.Since(c.last) < complainEvery {
		c.quiet++
		return
	}
	about := []any{"err", err}
	if c.quiet > 0 {
		about = append(about, "more", c.quiet)
	}
	c.last, c.quiet = time.Now(), 0
	c.log.Warn("telemetry could not be recorded or sent; botcore works on without it", about...)
}
