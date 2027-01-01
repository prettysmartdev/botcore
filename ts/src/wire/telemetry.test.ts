import assert from "node:assert/strict";
import { test } from "node:test";

import { createTraceState, diag, metrics, ROOT_CONTEXT, trace } from "@opentelemetry/api";
import type { MeterProvider, TracerProvider } from "@opentelemetry/api";

import { parseTraceparent } from "../core/index.js";
import { Telemetry, traceHeaders } from "./telemetry.js";
import type { Attrs } from "./telemetry.js";

const traceId = "0102030405060708090a0b0c0d0e0f10";
const spanId = "0102030405060708";
const remote = `00-${traceId}-${spanId}-01`;

test("a traceparent", () => {
  const span = { traceId, spanId, traceFlags: 1 };
  for (const [header, want] of [
    [remote, span],
    [`00-${traceId}-${spanId}-ff`, { ...span, traceFlags: 3 }],
    [`01-${traceId}-${spanId}-01-more`, span], // a later version may have more
    [`${remote}-more`, undefined],
    [`ff-${traceId}-${spanId}-01`, undefined],
    [`00-${"0".repeat(32)}-${spanId}-01`, undefined],
    [`00-${traceId}-${"0".repeat(16)}-01`, undefined],
    [`00-${traceId.toUpperCase()}-${spanId}-01`, undefined],
    [` ${remote}`, undefined],
    [`${remote}\n`, undefined],
    ["", undefined],
  ] as const) {
    assert.deepEqual(parseTraceparent(header), want, header);
  }
});

test("a tracestate that is too long is left out", () => {
  for (const [length, passed] of [[509, true], [510, false]] as const) {
    const state = `a=${"x".repeat(250)},b=${"y".repeat(length - 250 - 2)}`;
    const ctx = trace.setSpanContext(ROOT_CONTEXT, { traceId, spanId, traceFlags: 1, traceState: createTraceState(state) });
    const got = traceHeaders(ctx);
    assert.equal(got.traceparent, remote);
    assert.equal(got.tracestate !== undefined, passed && state.length <= 512, String(state.length));
  }
});

test("without providers nothing is recorded, and a stored trace goes on", () => {
  const t = new Telemetry();
  const span = t.turn({ parent: remote, state: "a=1" }, { turn: "u" });
  assert.deepEqual(traceHeaders(t.step(span.context, "step", {}).context), { traceparent: remote, tracestate: "a=1" });
  span.end("failed", new Error("x"));
  assert.deepEqual(traceHeaders(t.turn(undefined, {}).context), {});
  assert.deepEqual(traceHeaders(t.turn({ parent: "nonsense", state: "" }, {}).context), {});
  t.threadsHeld(1);
  t.threadsHeld(-1);
});

/** A provider that keeps what it gets. */
function memory() {
  const totals: Record<string, number> = {};
  const gauges = new Map<string, ((to: { observe(n: number): void }) => void)[]>();
  const createCounter = (name: string) => ({ add: (n: number) => (totals[name] = (totals[name] ?? 0) + n) });
  const createObservableUpDownCounter = (name: string) => {
    gauges.set(name, gauges.get(name) ?? []);
    return { addCallback: (fn: (to: { observe(n: number): void }) => void) => void gauges.get(name)!.push(fn) };
  };
  return {
    provider: { getMeter: () => ({ createCounter, createObservableUpDownCounter }) } as unknown as MeterProvider,
    // Only the last number counts, as with OpenTelemetry.
    totals: () => {
      for (const [name, callbacks] of gauges) for (const fn of callbacks) fn({ observe: (n) => (totals[name] = n) });
      return totals;
    },
  };
}

test("the gauges are of all runners that record with one provider", () => {
  const m = memory();
  const [a, b, client] = [1, 2, 3].map(() => new Telemetry(undefined, m.provider)) as [Telemetry, Telemetry, Telemetry];
  client.reconnect(); // it has none
  assert.deepEqual(m.totals(), { botcore_sdk_reconnects_total: 1 });
  a.threadsMax(3);
  b.threadsMax(4);
  b.threadsHeld(1);
  assert.deepEqual(m.totals(), { botcore_sdk_reconnects_total: 1, botcore_sdk_threads_max: 7, botcore_sdk_threads_held: 1 });
  a.threadsMax(-3);
  b.threadsHeld(-1);
  assert.deepEqual(m.totals(), { botcore_sdk_reconnects_total: 1, botcore_sdk_threads_max: 4, botcore_sdk_threads_held: 0 });
});

test("a provider for metrics that comes later counts", () => {
  const t = new Telemetry();
  t.reconnect();
  t.threadsMax(5);
  t.threadsHeld(2);
  const late = memory();
  metrics.setGlobalMeterProvider(late.provider);
  try {
    t.refresh();
    t.reconnect();
    assert.deepEqual(late.totals(), { botcore_sdk_reconnects_total: 1, botcore_sdk_threads_max: 5, botcore_sdk_threads_held: 2 });
    const second = new Telemetry(); // it starts after that
    second.threadsMax(3);
    second.threadsHeld(1);
    assert.deepEqual(late.totals(), { botcore_sdk_reconnects_total: 1, botcore_sdk_threads_max: 8, botcore_sdk_threads_held: 3 });
    second.threadsHeld(-1);
    second.threadsMax(-3);
    t.threadsHeld(-2);
    t.threadsMax(-5);
    assert.deepEqual(late.totals(), { botcore_sdk_reconnects_total: 1, botcore_sdk_threads_max: 0, botcore_sdk_threads_held: 0 });
  } finally {
    metrics.disable();
  }
});

// The first message from botcore can take a while. The second runner doesn't wait for it.
test("a runner from before the provider counts with one from after it", () => {
  const [first, second] = [new Telemetry(), new Telemetry()];
  first.threadsMax(3);
  first.threadsHeld(2);
  const late = memory();
  metrics.setGlobalMeterProvider(late.provider);
  try {
    second.threadsMax(5);
    second.threadsHeld(1);
    assert.deepEqual(late.totals(), { botcore_sdk_threads_max: 8, botcore_sdk_threads_held: 3 });
  } finally {
    for (const [t, max, held] of [[first, -3, -2], [second, -5, -1]] as const) {
      t.threadsMax(max);
      t.threadsHeld(held);
    }
    metrics.disable();
  }
});

test("two copies of the SDK count together", async () => {
  const another = `${new URL("./telemetry.js", import.meta.url).href}?another`;
  const { Telemetry: Copy } = (await import(another)) as { Telemetry: typeof Telemetry };
  assert.notEqual(Copy, Telemetry);
  const m = memory();
  for (const [T, n] of [[Telemetry, 3], [Copy, 5]] as const) {
    const t = new T(undefined, m.provider);
    t.threadsMax(n);
    t.threadsHeld(1);
    t.reconnect();
  }
  assert.deepEqual(m.totals(), { botcore_sdk_reconnects_total: 2, botcore_sdk_threads_max: 8, botcore_sdk_threads_held: 2 });
});

// Whatever a caller or botcore gives, a span has only ids, and so has the count of the turns. The same
// table is in the test for Go.
test("what a span may have", () => {
  const id = "0000007d-0000-4000-8000-000000000001";
  const [tenant, runtime] = ["t_90210012142c0334", "r_7ed847a4b7b754c2"];
  let got: unknown;
  const span = { spanContext: () => ({ traceId, spanId, traceFlags: 1 }), isRecording: () => true, setAttributes: (a: unknown) => (got = a) };
  const t = new Telemetry({ getTracer: () => ({ startSpan: () => span }) } as unknown as TracerProvider);
  for (const [attrs, want] of [
    [{ thread: id, turn: id }, { "botcore.thread.id": id, "botcore.turn.id": id }],
    [{ thread: "bct_1234567890abcdef_SECRETTOKENVALUE", turn: "bct_12345678_0123456789abcdef0123456" }, {}],
    [{ thread: `${id.slice(0, 35).toUpperCase()}F`, turn: `${id}0` }, {}],
    [{ thread: `${id.slice(0, 35)}\n`, turn: `${id}\n` }, {}],
    [{ tenantId: tenant, runtimeId: runtime }, { "botcore.tenant.id": tenant, "botcore.runtime.id": runtime }],
    [{ tenantId: runtime, runtimeId: tenant }, {}],
    [{ tenantId: "acme", runtimeId: "echo" }, {}],
    [{ tenantId: "t_acme", runtimeId: "r_echo" }, {}],
    [{ tenantId: `${tenant}x`, runtimeId: `${runtime}\n` }, {}],
    [{ tenantId: "t_90210012142c033F", runtimeId: "r_7ed847a4b7b754cg" }, {}],
    [{ tenantId: "t_90210012142c0 34", runtimeId: "r_7ed847a4b7b754cé" }, {}],
    [{ tenantId: ["acme"], thread: 5, runtimeId: {} }, {}],
  ] as [Attrs, object][]) {
    t.call(ROOT_CONTEXT, "client.events", {}).set(attrs);
    assert.deepEqual(got, want);
    const labels: unknown[] = [];
    const meter = { createCounter: () => ({ add: (_: number, of: unknown) => labels.push(of) }) };
    new Telemetry(undefined, { getMeter: () => meter } as unknown as MeterProvider).turnEnded(attrs.runtimeId, "done");
    assert.deepEqual(labels, [{ runtime_id: (want as Record<string, string>)["botcore.runtime.id"] ?? "other", status: "done" }]);
  }
});

test("what a provider throws is reported without its text", () => {
  const said: unknown[] = [];
  const say = (...args: unknown[]) => {
    said.push(args);
    throw new Error("the logger too");
  };
  diag.setLogger({ error: say, warn() {}, info() {}, debug() {}, verbose() {} });
  said.length = 0;
  const startSpan = () => {
    throw new Error("secret");
  };
  try {
    new Telemetry({ getTracer: () => ({ startSpan }) } as unknown as TracerProvider).call(ROOT_CONTEXT, "client.events", {}).endCall();
  } finally {
    diag.disable();
  }
  assert.deepEqual(said, [["botcore: a provider of telemetry threw while starting a span"]]);
});
