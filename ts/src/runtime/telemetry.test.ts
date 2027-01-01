// The same as in the tests of the SDK for Go, with the SDK of OpenTelemetry for Node.

import assert from "node:assert/strict";
import { test } from "node:test";

import { context, createContextKey, propagation, SpanStatusCode, trace } from "@opentelemetry/api";
import type { SpanContext } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from "@opentelemetry/sdk-metrics";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";

import { BotcoreError } from "../core/index.js";
import type { Assignment, Outcome } from "../wire/index.js";
import { badProviders, badText, hostile, instrumentHTTP, threadId, turnId, until } from "../wiretest/index.js";
import type { Hooks, Server } from "../wiretest/index.js";
import { Box, longTTL, on, start } from "./harness.test.js";
import type { Config, Turn } from "./index.js";

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const traceId = "0102030405060708090a0b0c0d0e0f10";
const remote = `00-${traceId}-0102030405060708-01`;

function memory() {
  const exporter = new InMemorySpanExporter();
  const tracerProvider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  const metrics = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
  const meterProvider = new MeterProvider({ readers: [new PeriodicExportingMetricReader({ exporter: metrics, exportIntervalMillis: 3_600_000 })] });
  const spans = (...names: string[]) =>
    exporter.getFinishedSpans().filter((s) => names.length === 0 || names.includes(s.name)).sort((a, b) => a.startTime[0] - b.startTime[0] || a.startTime[1] - b.startTime[1]);
  const totals = async () => {
    await meterProvider.forceFlush();
    const out: Record<string, number> = {};
    for (const m of metrics.getMetrics().at(-1)?.scopeMetrics.flatMap((s) => s.metrics) ?? []) {
      for (const p of m.dataPoints) {
        const labels = Object.entries(p.attributes).map(([k, v]) => `${k}=${String(v)}`).join(",");
        out[m.descriptor.name + (labels && `{${labels}}`)] = p.value as number;
      }
    }
    return out;
  };
  const one = (name: string): ReadableSpan => {
    const found = spans(name);
    assert.equal(found.length, 1, `${found.length} spans ${name}`);
    return found[0]!;
  };
  return { config: { tracerProvider, meterProvider }, tracer: tracerProvider.getTracer("test"), spans, totals, one };
}

const header = (s: ReadableSpan | SpanContext) => {
  const c = "spanContext" in s ? s.spanContext() : s;
  return `00-${c.traceId}-${c.spanId}-0${c.traceFlags}`;
};

// Ids of the form that botcore's have. A span has no others.
const th = threadId(1);
const tn = turnId(1);

// The identifiers of the names that the turns' thread has.
const ids = { tenantId: "t_90210012142c0334", runtimeId: "r_7ed847a4b7b754c2" };
const ofNames = { "botcore.tenant.id": ids.tenantId, "botcore.runtime.id": ids.runtimeId };

function traced(attempt: number, thread = th, turn = tn): Assignment {
  const a = on(thread, 4, turn);
  a.thread.scope = ["acme", "eng"];
  Object.assign(a.turn, { ...ids, attempt, trace: { parent: remote, state: "vendor=1" } });
  return a;
}

async function observe(config: Partial<Config>, hooks: Hooks, a: Assignment, run: (turn: Turn) => Promise<void> | void): Promise<Server> {
  const box = new Box({ run });
  const { s, stop } = await start(box, hooks, config);
  s.assign(a);
  await box.closed(a.thread.id);
  await stop();
  return s;
}

const done = (value: string): Outcome => ({ decision: "done", result: { value } });

test("the spans of a turn", async () => {
  const m = memory();
  const begin: Hooks["begin"] = ({ key, step }) => {
    if (step.kind === "ask") return done(`"blue"`);
    if (step.kind === "spawn") return done(`{"thread_id":"child"}`);
    if (step.kind === "join" || step.kind === "steer") return done("[]");
    return key === "old" ? done("1") : { decision: "run", attempt: 3 };
  };
  let inTurn: SpanContext | undefined;
  let inStep: SpanContext | undefined;
  const now = () => trace.getSpanContext(context.active());
  const s = await observe(m.config, { begin }, traced(2), async (turn) => {
    inTurn = now();
    await turn.step("work", "once", async (step) => {
      await null;
      inStep = now();
      step.text("some text");
    });
    assert.deepEqual(now(), inTurn);
    // A context without a span, and one with a span from elsewhere.
    await context.with(trace.deleteSpan(context.active()), () => turn.step("old", "pure", () => {}));
    const foreign = m.tracer.startSpan("foreign", { root: true });
    await context.with(trace.setSpan(context.active(), foreign), () => turn.ask("ask", { text: "" }));
    foreign.end();
    // A span that the runtime began below the turn's.
    await m.tracer.startActiveSpan("loop", async (loop) => {
      await turn.spawn("spawn", { runtime: "agent", input: "" });
      loop.end();
    });
    await turn.join(["child"]);
    await turn.steer("steer");
    for await (const _ of turn.history());
  });
  assert.deepEqual(s.ends, [{ turn: tn, status: "done" }]);

  const turn = m.one("turn");
  assert.equal(turn.parentSpanContext!.traceId, traceId);
  assert.equal(turn.parentSpanContext!.spanId, "0102030405060708");
  assert.equal(turn.spanContext().traceState!.serialize(), "vendor=1");
  assert.deepEqual({ ...turn.attributes }, {
    "botcore.thread.id": th, "botcore.turn.id": tn, ...ofNames,
    "botcore.attempt": 2, "botcore.status": "done",
  });
  assert.equal(inTurn!.spanId, turn.spanContext().spanId);
  const [work, old] = m.spans("step") as [ReadableSpan, ReadableSpan];
  assert.deepEqual({ ...work.attributes }, {
    "botcore.thread.id": th, "botcore.turn.id": tn, ...ofNames, "botcore.step.effect": "once", "botcore.attempt": 3, "botcore.status": "done",
  });
  assert.deepEqual({ ...old.attributes }, {
    "botcore.thread.id": th, "botcore.turn.id": tn, ...ofNames, "botcore.step.effect": "pure", "botcore.status": "replayed",
  });
  assert.equal(inStep!.spanId, work.spanContext().spanId);
  for (const span of [work, old, m.one("ask"), m.one("join"), m.one("steer"), m.one("loop")]) {
    assert.equal(span.parentSpanContext?.spanId, turn.spanContext().spanId, span.name);
    if (span.name !== "loop") assert.deepEqual({ ...span.attributes, ...ofNames }, span.attributes, span.name);
  }
  assert.equal(m.one("spawn").parentSpanContext?.spanId, m.one("loop").spanContext().spanId);

  // Every call says which span it is for.
  assert.deepEqual(s.parents("BeginStep"), [work, old, m.one("ask"), m.one("spawn"), m.one("join"), m.one("steer")].map(header));
  assert.deepEqual(s.parents("CommitStep"), [header(work)]);
  assert.deepEqual([...new Set(s.parents("StreamText"))], [header(work)]);
  assert.deepEqual(s.parents("EndTurn"), [header(turn)]);
  assert.deepEqual(s.parents("ListEvents"), [header(turn)]);
  for (const method of ["Work", "AcceptTurn", "SaveRefs"]) assert.ok(s.parents(method).every((p) => p === ""), method);
  assert.deepEqual(await m.totals(), {
    "botcore_sdk_threads_held": 0, "botcore_sdk_threads_max": 0, [`botcore_sdk_turns_total{runtime_id=${ids.runtimeId},status=done}`]: 1,
  });
});

// The names are not in the place of the identifiers.
test("a botcore from before the identifiers sends none", async () => {
  const m = memory();
  const a = traced(1);
  delete a.turn.tenantId;
  delete a.turn.runtimeId;
  await observe(m.config, {}, a, async (turn) => void (await turn.step("step", "pure", () => 1)));
  assert.deepEqual({ ...m.one("turn").attributes }, { "botcore.thread.id": th, "botcore.turn.id": tn, "botcore.attempt": 1, "botcore.status": "done" });
  const totals = await m.totals();
  assert.equal(totals["botcore_sdk_turns_total{runtime_id=other,status=done}"], 1);
  const all = JSON.stringify([m.spans().map((s) => [s.name, s.attributes]), totals]);
  assert.ok(!/acme|agent/.test(all), all);
});

const secret = "tr0ub4dor";
const fine = () => 1;
const throwing = (err: Error) => () => {
  throw err;
};

for (const [name, c] of Object.entries<{ hooks?: Hooks; fn?: () => unknown; turn: string[]; step: string[] }>({
  "failed": { fn: throwing(new Error(secret)), turn: ["failed", "other"], step: ["failed", "other"] },
  "a code of the runtime's own": { fn: throwing(new BotcoreError(secret as never)), turn: ["failed", "other"], step: ["failed", "other"] },
  "parked": { hooks: { begin: () => ({ decision: "parked" }) }, turn: ["parked"], step: ["parked"] },
  "unknown": { hooks: { begin: () => ({ decision: "unknown" }) }, turn: ["failed", "outcome_unknown"], step: ["unknown", "outcome_unknown"] },
  "lost": { hooks: { commit: throwing(new BotcoreError("lease_lost")) }, turn: ["lost", "lease_lost"], step: ["lost", "lease_lost"] },
  "the end is refused": { hooks: { end: throwing(new BotcoreError("denied")) }, turn: ["unknown", "denied"], step: ["done"] },
  "the end comes too late": { hooks: { end: throwing(new BotcoreError("lease_lost")) }, turn: ["lost", "lease_lost"], step: ["done"] },
})) {
  test(`what became of a turn: ${name}`, async () => {
    const m = memory();
    await observe(m.config, c.hooks ?? {}, traced(1), async (turn) => void (await turn.step("step", "once", c.fn ?? fine)));
    const fate = (s: ReadableSpan) => [s.attributes["botcore.status"], ...(s.status.message ? [s.status.message] : [])];
    assert.deepEqual([fate(m.one("turn")), fate(m.one("step"))], [c.turn, c.step]);
    const totals = await m.totals();
    assert.equal(totals[`botcore_sdk_turns_total{runtime_id=${ids.runtimeId},status=${c.turn[0]}}`], 1);
    const all = JSON.stringify([m.spans().map((s) => [s.name, s.attributes, s.status, s.events]), totals]);
    assert.ok(!all.includes(secret), all);
  });
}

for (const name of ["cancelled", "stopped"]) {
  test(`what became of a turn that is ${name}`, async () => {
    const m = memory();
    const box = new Box({
      run: async (turn) => {
        await turn.step("step", "pure", (step) => new Promise((_, reject) => {
          step.signal.addEventListener("abort", () => reject(step.signal.reason as Error));
        }));
      },
    });
    const { s, stop } = await start(box, {}, m.config);
    s.assign(traced(1));
    await until("the step", () => s.calls("beginStep") === 1);
    if (name === "cancelled") s.cancel(th, tn);
    else await stop();
    await box.closed(th);
    for (const span of [m.one("turn"), m.one("step")]) {
      assert.equal(span.attributes["botcore.status"], name);
      assert.equal(span.status.message, undefined);
    }
    await stop();
  });
}

test("without a stored span, the turn begins a trace", async () => {
  const m = memory();
  // The span that the program runs the runner in has nothing to do with it.
  await m.tracer.startActiveSpan("program", async (program) => {
    const s = await observe(m.config, {}, on("th", 4, "turn", longTTL), async (turn) => void (await turn.step("step", "pure", fine)));
    assert.ok([...s.parents("Work"), ...s.parents("AcceptTurn"), ...s.parents("SaveRefs")].every((p) => p === ""));
    program.end();
  });
  assert.equal(m.one("turn").parentSpanContext, undefined);
  assert.equal(m.one("step").parentSpanContext!.spanId, m.one("turn").spanContext().spanId);
});

test("without a tracer, a stored trace is passed on", async () => {
  for (const a of [traced(1), on("th", 4, "turn")]) {
    let inStep: SpanContext | undefined;
    const s = await observe({}, {}, a, async (turn) => {
      await turn.step("step", "pure", () => void (inStep = trace.getSpanContext(context.active())));
    });
    const want = a.turn.trace?.parent ?? "";
    for (const method of ["BeginStep", "CommitStep", "EndTurn"]) assert.deepEqual(s.parents(method), [want], method);
    assert.equal(inStep?.traceId ?? "", want && traceId);
  }
});

test("the metrics of a runner", async () => {
  const m = memory();
  let end = () => {};
  const box = new Box({ run: () => new Promise((resolve) => (end = resolve)) });
  const { s, stop } = await start(box, {}, { meterProvider: m.config.meterProvider });
  s.assign(on("th", 4, "turn"));
  await until("the turn", () => box.calls.includes("run turn"));
  assert.deepEqual(await m.totals(), { botcore_sdk_threads_held: 1, botcore_sdk_threads_max: 3 });
  s.dropStream();
  await until("the reconnect", () => s.calls("work") === 2);
  assert.equal((await m.totals()).botcore_sdk_reconnects_total, 1);
  end();
  await box.closed();
  await stop();
  const { botcore_sdk_threads_held: held, botcore_sdk_threads_max: max } = await m.totals();
  assert.deepEqual([held, max], [0, 0]);
});

/** Serves three turns, and returns what came of it. */
async function serve(config: Partial<Config>): Promise<unknown> {
  let ran = 0;
  const box = new Box({
    async run(turn) {
      await turn.step("work", "once", (step) => {
        ran++;
        step.setRef("box", "b2");
        return 1;
      });
      await turn.steer("steer");
      if (turn.id === "fails") throw new Error("the runtime's own");
      turn.setResult("fine");
    },
  });
  const begin: Hooks["begin"] = ({ step }) => (step.kind === "steer" ? done("[]") : { decision: "run", attempt: 1 });
  const { s, stop } = await start(box, { begin }, config);
  for (const [i, id] of ["one", "fails", "two"].entries()) {
    if (i === 2) {
      s.dropStream();
      await until("the reconnect", () => s.calls("work") === 2);
    }
    const a = on("th", i + 1, id);
    a.turn.trace = { parent: remote, state: "" };
    s.assign(a);
    await until("the thread to be given up", () => s.saves.length === i + 1 && box.calls.filter((c) => c === "close th").length === i + 1);
  }
  await stop();
  assert.ok(!JSON.stringify([s.ends, s.commits]).includes(badText));
  return { ran, calls: box.calls, begins: s.begins, commits: s.commits, ends: s.ends, saves: s.saves, accepts: s.accepts.length, streams: s.hellos.length };
}

// Whatever a provider does, the turns, what is stored of them, the slots and the work stream are as
// without it.
test("a provider that throws", async (t) => {
  const bad = () => {
    throw new Error(`bad provider: ${badText}`);
  };
  const processor = (p: object) => {
    const fine = { onStart() {}, onEnd() {}, forceFlush: async () => {}, shutdown: async () => {} };
    return { tracerProvider: new TracerProvider({ spanProcessors: [{ ...fine, ...p }] }) };
  };
  propagation.setGlobalPropagator({ inject: bad, extract: bad, fields: () => [] });
  try {
    const want = (await serve({})) as { ran: number; ends: { status: string; error?: string }[] };
    assert.deepEqual([want.ran, want.ends.map((e) => e.error ?? e.status)], [3, ["done", "the runtime's own", "done"]]);
    for (const [name, config] of [
      ...hostile.map((at) => [at, badProviders(at)] as const),
      ["a processor in onStart", processor({ onStart: bad })],
      ["a processor in onEnd", processor({ onEnd: bad })],
      ["a sampler", { tracerProvider: new TracerProvider({ sampler: { shouldSample: bad, toString: () => "bad" } }) }],
    ] as const) {
      await t.test(name, async () => assert.deepEqual(await serve(config), want));
    }
  } finally {
    propagation.disable();
  }
});

test("a span ends after what it is about is stored", async () => {
  const stored: Record<string, number> = {};
  const box = new Box({ run: async (turn) => void (await turn.step("step", "once", fine)) });
  let calls = (_: "commitStep" | "endTurn") => 0;
  const onEnd = ({ name }: ReadableSpan) => void (stored[name] = calls(name === "step" ? "commitStep" : "endTurn"));
  const processor = { onStart() {}, onEnd, forceFlush: async () => {}, shutdown: async () => {} };
  const { s, stop } = await start(box, {}, { tracerProvider: new TracerProvider({ spanProcessors: [processor] }) });
  calls = (method) => s.calls(method);
  s.assign(traced(1));
  await box.closed(th);
  await stop();
  assert.deepEqual(stored, { step: 1, turn: 1 });
});

// A worker that was started in one turn can do the steps of another. If both were submitted in one
// trace, only their identity tells them apart.
test("a step in the context of another turn", async () => {
  const m = memory();
  const job = Promise.withResolvers<() => Promise<unknown>>();
  const finished = Promise.withResolvers<void>();
  const box = new Box({
    async run(turn) {
      if (turn.id === tn) await (await job.promise)().finally(finished.resolve);
      else job.resolve(() => turn.step("step", "pure", () => turn.step("below", "once", fine)));
      await finished.promise;
    },
  });
  const { s, stop } = await start(box, {}, m.config);
  s.assign(traced(1));
  s.assign(traced(1, threadId(2), turnId(2)));
  await box.closed(th);
  await box.closed(threadId(2));
  await stop();
  // By their effects: both can begin in the same millisecond, which leaves their order open.
  const [step, below] = ["pure", "once"].map((e) => m.spans("step").find((x) => x.attributes["botcore.step.effect"] === e)!) as [ReadableSpan, ReadableSpan];
  assert.equal(m.spans("step").length, 2);
  const own = m.spans("turn").find((x) => x.attributes["botcore.turn.id"] === turnId(2))!;
  assert.equal(step.parentSpanContext!.spanId, own.spanContext().spanId);
  assert.equal(below.parentSpanContext!.spanId, step.spanContext().spanId);
});

test("a step that the runtime itself gives up is no failure", async () => {
  const m = memory();
  const s = await observe(m.config, {}, traced(1), async (turn) => {
    const stop = new AbortController();
    const step = turn.step("step", "pure", ({ signal }) => {
      stop.abort();
      signal.throwIfAborted();
    }, { signal: stop.signal });
    await assert.rejects(step);
  });
  assert.equal(m.one("step").attributes["botcore.status"], "cancelled");
  assert.equal(m.one("step").status.message, undefined);
  assert.equal(s.commits.length, 0);
});

// What a runtime throws, and the reason of a signal of its own, can break when they are read. The
// span still ends. The runtime gets back what it threw, and never what a getter did.
test("a step that ends with what can't be read", async (t) => {
  const odd = Object.defineProperty(new Error("odd"), "cause", {
    get: () => {
      throw new Error("no cause");
    },
  });
  const plain = new Error("plain");
  const unreadable = "something was thrown that can't be read as an error";
  const abort = (stop: AbortController, thrown: Error) => () => {
    stop.abort(odd);
    throw thrown;
  };
  const cases: [string, string, string, unknown, (turn: Turn, stop: AbortController) => Promise<unknown>][] = [
    ["thrown by the step", "step", "failed", odd, (turn) => turn.step("work", "pure", () => Promise.reject(odd))],
    ["the reason, thrown by the step", "step", "failed", odd,
      (turn, stop) => turn.step("work", "pure", abort(stop, odd), { signal: stop.signal })],
    ["the reason, and another error thrown", "step", "failed", plain,
      (turn, stop) => turn.step("work", "pure", abort(stop, plain), { signal: stop.signal })],
    ["the reason, before a question", "ask", "cancelled", unreadable, (turn, stop) => {
      stop.abort(odd);
      return turn.ask("ask", { text: "" }, { signal: stop.signal });
    }],
    ["the reason, during a question", "ask", "cancelled", unreadable, (turn, stop) => {
      setTimeout(() => stop.abort(odd), 50);
      return turn.ask("ask", { text: "" }, { signal: stop.signal });
    }],
  ];
  for (const [name, span, status, want, run] of cases) {
    await t.test(name, async () => {
      const m = memory();
      const over = Promise.withResolvers<Outcome>();
      const begin: Hooks["begin"] = ({ step }) => (step.kind === "ask" ? over.promise : { decision: "run", attempt: 1 });
      let got: unknown;
      await observe(m.config, { begin }, traced(1), async (turn) => void (got = await run(turn, new AbortController()).catch((err: unknown) => err)));
      over.resolve(done("1"));
      assert.equal(typeof want === "string" ? (got as Error).message : got, want);
      const { attributes, status: { code, message } } = m.one(span);
      assert.equal(attributes["botcore.status"], status);
      const failed = status === "failed";
      assert.deepEqual([attributes["error.type"], code, message], failed ? ["other", SpanStatusCode.ERROR, "other"] : [undefined, SpanStatusCode.UNSET, undefined]);
    });
  }
});

// A program can keep things of its own in the context, such as a logger.
test("a step keeps the values of the active context", async () => {
  const key = createContextKey("mine");
  const m = memory();
  for (const config of [{}, m.config]) {
    for (const a of [on("th", 4, "turn"), traced(1)]) {
      const got: unknown[] = [];
      await observe(config, {}, a, async (turn) => {
        const read = () => void got.push(context.active().getValue(key));
        const mine = context.active().setValue(key, "v");
        await context.with(mine, () => turn.step("one", "pure", read));
        const foreign = trace.setSpanContext(mine, { traceId: "0a".repeat(16), spanId: "0b".repeat(8), traceFlags: 1 });
        await context.with(foreign, () => turn.step("two", "pure", read));
      });
      assert.deepEqual(got, ["v", "v"]);
    }
  }
});

test("a runner over an instrumented HTTP", async () => {
  const m = memory();
  const undo = instrumentHTTP(m.tracer);
  let s: Server;
  try {
    s = await observe(m.config, {}, traced(1), async (turn) => void (await turn.step("step", "once", fine)));
    await until("the last span", () => m.spans("HTTP Work").length === 1);
  } finally {
    undo();
  }
  const of = (name: string) => m.one(name).spanContext().spanId;
  for (const [method, up] of [
    ["BeginStep", of("step")], ["CommitStep", of("step")], ["EndTurn", of("turn")],
    ["Work", undefined], ["AcceptTurn", undefined], ["SaveRefs", undefined], // of no turn's, so they begin traces of their own
  ] as const) {
    const request = m.one(`HTTP ${method}`);
    assert.equal(request.parentSpanContext?.spanId, up, method);
    assert.deepEqual(s.parents(method), [header(request)]);
  }
});
