// Providers and an instrumentation of OpenTelemetry, for the tests of the SDK's telemetry.

import http from "node:http";
import { syncBuiltinESMExports } from "node:module";

import { context, SpanKind } from "@opentelemetry/api";
import type { MeterProvider, Span, SpanContext, Tracer, TracerProvider } from "@opentelemetry/api";

/** The calls that a provider can throw in. "nothing" is one that returns undefined. */
export const hostile = ["tracer", "start", "nothing", "context", "recording", "attributes", "status", "end", "meter", "instrument", "add"] as const;

/** A text that the exceptions have. It must not get anywhere. */
export const badText = "tr0ub4dor";

/** Providers that throw in one of the calls. */
export function badProviders(at: (typeof hostile)[number]): { tracerProvider: TracerProvider; meterProvider: MeterProvider } {
  const now = (call: string) => {
    if (call === at) throw new Error(`bad provider: ${badText}`);
  };
  const sc: SpanContext = { traceId: "0a".repeat(16), spanId: "0b".repeat(8), traceFlags: 1 };
  const span = {
    spanContext: () => (now("context"), sc),
    isRecording: () => (now("recording"), true),
    setAttribute: () => now("attributes"),
    setAttributes: () => now("attributes"),
    setStatus: () => now("status"),
    end: () => now("end"),
  } as unknown as Span;
  const startSpan = () => (now("start"), at === "nothing" ? undefined : span);
  const instrument = () => (now("instrument"), { add: () => now("add"), addCallback: () => now("add") });
  const meter = { createCounter: instrument, createObservableUpDownCounter: instrument };
  return {
    tracerProvider: { getTracer: () => (now("tracer"), { startSpan }) } as unknown as TracerProvider,
    meterProvider: { getMeter: () => (now("meter"), meter) } as unknown as MeterProvider,
  };
}

/**
 * Does with each request of Node's what @opentelemetry/instrumentation-http does: makes a span "HTTP
 * <method>" below the active one, and names that in the header, also in place of one that is there.
 * It returns how to stop that.
 */
export function instrumentHTTP(tracer: Tracer): () => void {
  const original = http.request;
  http.request = ((url: string | URL, options: http.RequestOptions, done: (res: http.IncomingMessage) => void) => {
    const span = tracer.startSpan(`HTTP ${String(url).split("/").at(-1)}`, { kind: SpanKind.CLIENT }, context.active());
    const { traceId, spanId, traceFlags } = span.spanContext();
    options = { ...options, headers: { ...(options.headers as http.OutgoingHttpHeaders), traceparent: `00-${traceId}-${spanId}-0${traceFlags}` } };
    const request = original(url, options, done);
    request.on("close", () => span.end());
    return request;
  }) as typeof original;
  syncBuiltinESMExports();
  return () => {
    http.request = original;
    syncBuiltinESMExports();
  };
}
