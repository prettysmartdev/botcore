import type { MeterProvider, TracerProvider } from "@opentelemetry/api";

/** The part of a program's configuration that says where the data goes. */
export interface TelemetryConfig {
  traces_url?: string;
  metrics_url?: string;
}

/**
 * Sends each span to the suite when it ends, and the metrics five times a second, and has the active
 * context follow what is awaited. Without a URL there is no provider, which is the SDK's default.
 */
export async function startTelemetry({ traces_url, metrics_url }: TelemetryConfig): Promise<{
  providers: { tracerProvider?: TracerProvider; meterProvider?: MeterProvider };
  stop: () => Promise<void>;
}> {
  if (!traces_url || !metrics_url) return { providers: {}, stop: () => Promise.resolve() };
  // Loaded only here, because it takes a while and few scenarios want it.
  const { context, createTraceState } = await import("@opentelemetry/api");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  const { OTLPMetricExporter } = await import("@opentelemetry/exporter-metrics-otlp-proto");
  const { OTLPTraceExporter } = await import("@opentelemetry/exporter-trace-otlp-proto");
  const { MeterProvider, PeriodicExportingMetricReader } = await import("@opentelemetry/sdk-metrics");
  const { ParentBasedSampler, SamplingDecision, SimpleSpanProcessor, TracerProvider } = await import("@opentelemetry/sdk-trace");
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

  // Every trace that the program begins gets a tracestate. So the suite sees whether the SDK passes that on.
  const traceState = createTraceState("conformance=begun");
  const root = { shouldSample: () => ({ decision: SamplingDecision.RECORD_AND_SAMPLED, traceState }), toString: () => "marking" };
  const tracerProvider = new TracerProvider({
    sampler: new ParentBasedSampler({ root }),
    spanProcessors: [new SimpleSpanProcessor({ exporter: new OTLPTraceExporter({ url: traces_url }) })],
  });
  const exporter = new OTLPMetricExporter({ url: metrics_url });
  const meterProvider = new MeterProvider({ readers: [new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 200, exportTimeoutMillis: 200 })] });
  return {
    providers: { tracerProvider, meterProvider },
    stop: async () => void (await Promise.all([tracerProvider.shutdown(), meterProvider.shutdown()])),
  };
}
