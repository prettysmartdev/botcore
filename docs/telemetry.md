# Traces and metrics

botcore, the runners and the clients make spans and metrics with OpenTelemetry. Together they show a turn as one trace: the call that submitted it, its time in the queue, each run on a runner, and each step. Nothing is sent anywhere until you say where to. No input, output, result or text of an error is in any of it, and no name of a tenant or a runtime.

You need a place that takes OTLP over HTTP, such as an OpenTelemetry Collector. It usually listens on port 4318. Each of the three parts works without the others.

## botcore

`botcore serve` and `botcore dev` read the usual variables of OpenTelemetry:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 botcore dev
```

The metrics are also at `/metrics`, for Prometheus.

## Go

The SDK uses the global providers of OpenTelemetry, or those in `TracerProvider` and `MeterProvider` of `runtime.Config` and `client.Config`. Your program sets them, and stops them at its end:

```go
import (
	"context"
	"errors"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace"
)

// startTelemetry sends spans and metrics to OTEL_EXPORTER_OTLP_ENDPOINT, under the
// name in OTEL_SERVICE_NAME. Call what it returns when the program ends.
func startTelemetry(ctx context.Context) (stop func(context.Context) error, err error) {
	spans, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	metrics, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, err
	}
	tracers := trace.NewTracerProvider(trace.WithBatcher(spans))
	meters := metric.NewMeterProvider(metric.WithReader(metric.NewPeriodicReader(metrics)))
	otel.SetTracerProvider(tracers)
	otel.SetMeterProvider(meters)
	return func(ctx context.Context) error {
		return errors.Join(tracers.Shutdown(ctx), meters.Shutdown(ctx))
	}, nil
}
```

The spans of a model client are below the step that called it, if the client gets the `ctx` of the step.

## TypeScript

The SDK uses the global providers of OpenTelemetry, or `tracerProvider` and `meterProvider` in the configuration of `run` and `Client`. The SDK of OpenTelemetry for Node sets the global ones:

```sh
npm install @opentelemetry/sdk-node
```

```ts
import { NodeSDK } from "@opentelemetry/sdk-node";

// Sends to OTEL_EXPORTER_OTLP_ENDPOINT, under the name in OTEL_SERVICE_NAME.
const telemetry = new NodeSDK();
telemetry.start();

// At the end of the program:
await telemetry.shutdown();
```

- `@opentelemetry/api` is a peer dependency of `@botcore/sdk`, so that both use one copy. With two, the SDK doesn't see your providers. npm installs it by itself. `npm ls @opentelemetry/api` shows how many there are.
- Which span is active is up to a context manager. `NodeSDK` sets one. If you build the providers yourself, set `AsyncLocalStorageContextManager` of `@opentelemetry/context-async-hooks`. Without one, the spans of a model client are not below their step, and a submit isn't in its caller's trace.

## What you see

- `client.submit`, with botcore's `submit` below it, and the turn's `turn` below that. A turn that was parked, or whose runner was lost, has one `turn` for each run.
- A `step`, `ask`, `spawn`, `join` or `steer` for each call below the `turn`. Your own spans in a step are below that step.
- The turn of a child is a trace of its own, with a link to the `spawn`.
- The metrics `botcore_sdk_threads_held` and `botcore_sdk_threads_max` are the slots in use and all slots, and `botcore_sdk_turns_total` counts the runs of turns by how they ended.

The names of your tenants and runtimes are not in what is sent. There are identifiers in their place, the same ones in botcore's telemetry and in that of the SDKs: `botcore.tenant.id` and `botcore.runtime.id` in spans, `tenant_id` and `runtime_id` in metrics. Each is random, and the database makes it when it first stores the name. To get from one to its name, ask botcore, with the setting of the instances for the database:

```sh
botcore tenants t_90210012142c0334
botcore runtimes r_7ed847a4b7b754c2
```

An app can do the same with `ListTenants` and `ListRuntimes` of the client (`listTenants` and `listRuntimes` in TypeScript).

If you restore a backup, a name that was stored after it gets a new identifier. In a new database every name does. Then change the dashboards and alerts that name one.

Send spans in batches, as above. A provider that sends each span at once holds up the turn while it does, and in TypeScript the whole process.

[`operations.md`](../aspec/devops/operations.md#monitoring) lists all spans, attributes, metrics and variables.
