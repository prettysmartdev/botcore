// Package telemetry sends the spans and the metrics of the Go conformance programs to
// the suite.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Config is the part of a program's configuration that says where the data goes.
type Config struct {
	TracesURL  string `json:"traces_url"`
	MetricsURL string `json:"metrics_url"`
}

// Start returns a provider that sends each span when it ends, one that sends the
// metrics five times a second, and what to call at the end of the program. Without a
// URL a provider is nil, which is the SDK's default.
func (c Config) Start() (trace.TracerProvider, metric.MeterProvider, func(), error) {
	ctx := context.Background()
	var tracers trace.TracerProvider
	var meters metric.MeterProvider
	var stops []func(context.Context) error
	if c.TracesURL != "" {
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(c.TracesURL))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("sending spans to %s: %w", c.TracesURL, err)
		}
		p := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sdktrace.ParentBased(marking{})))
		tracers, stops = p, append(stops, p.Shutdown)
	}
	if c.MetricsURL != "" {
		exporter, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(c.MetricsURL))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("sending metrics to %s: %w", c.MetricsURL, err)
		}
		p := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(200*time.Millisecond))))
		meters, stops = p, append(stops, p.Shutdown)
	}
	return tracers, meters, func() {
		var all error
		for _, stop := range stops {
			all = errors.Join(all, stop(ctx))
		}
		if all != nil {
			slog.Error("the last telemetry wasn't sent", "err", all)
		}
	}, nil
}

// marking takes every trace that the program begins, and gives it a tracestate. So the
// suite sees whether the SDK passes that on.
type marking struct{}

func (marking) ShouldSample(sdktrace.SamplingParameters) sdktrace.SamplingResult {
	state, _ := trace.ParseTraceState("conformance=begun")
	return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample, Tracestate: state}
}

func (marking) Description() string { return "marking" }
