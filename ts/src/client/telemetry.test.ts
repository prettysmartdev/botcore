import assert from "node:assert/strict";
import { after, test } from "node:test";

import { context, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";

import { BotcoreError } from "../core/index.js";
import { badProviders, hostile, instrumentHTTP, Server, threadId, turnId, unreachable, until } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Client } from "./index.js";
import type { Config } from "./index.js";

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

function memory() {
  const exporter = new InMemorySpanExporter();
  return { exporter, tracerProvider: new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] }) };
}

async function setup(config: Pick<Config, "tracerProvider" | "meterProvider"> = {}, hooks?: Hooks) {
  const s = await Server.start(hooks);
  const c = new Client({ url: s.url, token: "secret", ...config });
  closing.push(() => c.close(), () => s.close());
  return { c, s };
}

const remote = { traceId: "0102030405060708090a0b0c0d0e0f10", spanId: "0102030405060708", traceFlags: 1 };
const below = <T>(fn: () => T): T => context.with(trace.setSpanContext(context.active(), remote), fn);
const header = (s: ReadableSpan) => `00-${s.spanContext().traceId}-${s.spanContext().spanId}-01`;

// Ids of the form that botcore's have. A span has no others.
const th = threadId(9);
const tn = turnId(9);

// The same table is in the test of the client for Go. The words in the calls must not be in a span.
const calls: [name: string, method: string, call: (c: Client) => Promise<unknown>, attributes: Record<string, unknown>][] = [
  ["client.create", "CreateThread", (c) => c.create({ scope: ["secret", "secret"], runtime: "secret", labels: { secret: "secret" } }),
    { "botcore.thread.id": threadId(1) }],
  ["client.submit", "Submit", (c) => c.submit(th, { text: "secret", key: "secret", mode: "steer" }),
    { "botcore.thread.id": th, "botcore.turn.id": turnId(1), "botcore.submit.mode": "steer", "botcore.outcome": "steered" }],
  ["client.submit", "Submit", (c) => c.submit(th, { text: "secret" }),
    { "botcore.thread.id": th, "botcore.turn.id": turnId(2), "botcore.submit.mode": "queue", "botcore.outcome": "queued" }],
  ["client.answer", "Answer", (c) => c.answer(th, tn, "secret", "secret"),
    { "botcore.thread.id": th, "botcore.turn.id": tn, "botcore.outcome": "accepted" }],
  ["client.answer", "Answer", (c) => c.answer(th, tn, "secret", "secret"),
    { "botcore.thread.id": th, "botcore.turn.id": tn, "botcore.outcome": "answered" }],
  ["client.cancel", "Cancel", (c) => c.cancelTurn(tn), { "botcore.turn.id": tn }],
  ["client.cancel", "Cancel", (c) => c.cancelThread(th), { "botcore.thread.id": th }],
  ["client.cancel", "Cancel", (c) => c.cancelTree(th), { "botcore.thread.id": th }],
  ["client.delete", "Delete", (c) => c.delete(th), { "botcore.thread.id": th }],
  ["client.delete", "Delete", (c) => c.deleteTree(th), { "botcore.thread.id": th }],
  // Whoever calls the app chose this, so it can be anything.
  ["client.events", "ListEvents", (c) => c.events("a secret"), {}],
  ["client.put_bot", "PutBot", (c) => c.putBot({ name: "secret", runtime: "secret", refs: { secret: "secret" } }), {}],
  ["client.get_bot", "GetBot", (c) => c.getBot("secret"), {}],
  ["client.list_threads", "ListThreads", (c) => c.listThreads({ under: ["secret"], runtime: "secret" }), {}],
  ["client.list_turns", "ListTurns", (c) => c.listTurns(th), { "botcore.thread.id": th }],
  ["client.list_runners", "ListRunners", (c) => c.listRunners({ page: "secret" }), {}],
  ["client.list_tenants", "ListTenants", (c) => c.listTenants({ ids: ["secret"] }), {}],
  ["client.list_runtimes", "ListRuntimes", (c) => c.listRuntimes({ ids: ["secret"] }), {}],
];

test("each call has a span, and botcore gets to know it", async () => {
  const { exporter, tracerProvider } = memory();
  const { c, s } = await setup({ tracerProvider });
  s.listed.threads = [{
    id: th, scope: ["acme"], runtime: "echo", bot: "", botVersion: 0, status: "idle", unfinishedTurns: 0, runtimeVersion: "", questionOpen: false,
    runner: "", leaseExpired: false, created: new Date(0), active: new Date(0),
  }];
  const granted = c.withGrant({ scope: ["acme"], verbs: ["read"] });
  for (const [i, [name, method, call, attributes]] of calls.entries()) {
    await below(() => call(granted));
    assert.equal(exporter.getFinishedSpans().length, i + 1, name);
    const span = exporter.getFinishedSpans()[i]!;
    assert.deepEqual([span.name, span.kind, span.parentSpanContext?.spanId], [name, SpanKind.CLIENT, remote.spanId]);
    assert.deepEqual({ ...span.attributes }, attributes, name);
    assert.equal(s.parents(method).at(-1), header(span), name);
  }
  assert.ok(s.headers.every((h) => h["botcore-grant"] === "read;acme"));
  assert.ok(!JSON.stringify(exporter.getFinishedSpans().map((x) => [x.name, x.attributes, x.status, x.events])).includes("secret"));
});

test("a call that fails", async () => {
  const { exporter, tracerProvider } = memory();
  const { c, s } = await setup({ tracerProvider });
  s.failNext("submit", new BotcoreError("busy", "secret"), unreachable);
  for (const code of ["busy", "unreachable"]) {
    await assert.rejects(c.submit(th, "x"));
    const span = exporter.getFinishedSpans().at(-1)!;
    assert.deepEqual([span.status.message, span.attributes["error.type"], span.parentSpanContext], [code, code, undefined]);
  }
});

// The names in a call are in no span, whether botcore takes the call or not.
test("the spans of calls have no names", async () => {
  const { exporter, tracerProvider } = memory();
  const { c, s } = await setup({ tracerProvider });
  for (const method of ["createThread", "putBot", "listThreads", "subscribe"] as const) s.failNext(method, new BotcoreError("denied"));
  const names = ["victim", "secret"];
  const follow = async () => {
    for await (const _ of c.subscribe({ under: names })) return;
  };
  const all = [
    () => c.create({ scope: names, runtime: "secret" }),
    () => c.putBot({ name: "secret", runtime: "secret" }),
    () => c.listThreads({ under: names, runtime: "secret" }),
    follow,
  ];
  for (const call of all) await assert.rejects(call);
  for (const call of all) await call();
  const spans = exporter.getFinishedSpans();
  assert.deepEqual(spans.map((x) => x.status.message), [...Array(4).fill("denied"), ...Array(4).fill(undefined)]);
  const said = JSON.stringify(spans.map((x) => [x.name, x.attributes, x.status, x.events]));
  assert.ok(!/victim|secret/.test(said), said);
});

// Without types, anything can be given.
test("a scope that is no list is refused, and the span of the call ends", async () => {
  const { exporter, tracerProvider } = memory();
  for (const config of [{}, { tracerProvider }]) {
    const { c, s } = await setup(config);
    await assert.rejects(c.create({ scope: "acme" as never, runtime: "echo" }), { code: "invalid" });
    await assert.rejects(c.listThreads({ under: "acme" as never }), { code: "invalid" });
    await assert.rejects(
      (async () => {
        for await (const _ of c.subscribe({ under: "acme" as never })) return;
      })(),
      { code: "invalid" },
    );
    assert.equal(s.headers.length, 0);
  }
  assert.deepEqual(exporter.getFinishedSpans().map((x) => x.name), ["client.create", "client.list_threads", "client.subscribe"]);
});

for (const [name, reason, kind, failed] of [
  ["cancelled", undefined, "cancelled", undefined],
  ["with a reason", new Error("the user has left"), "cancelled", undefined],
  ["too late", new DOMException("late", "TimeoutError"), "deadline_exceeded", "deadline_exceeded"],
] as const) {
  test(`the span of a call that is given up: ${name}`, async () => {
    const { exporter, tracerProvider } = memory();
    const { c } = await setup({ tracerProvider });
    const stop = new AbortController();
    const call = c.cancelTurn(tn, { signal: stop.signal });
    stop.abort(reason);
    await assert.rejects(call);
    const span = exporter.getFinishedSpans()[0]!;
    assert.deepEqual([span.attributes["error.type"], span.status.message], [kind, failed]);
    assert.equal(span.status.code, failed ? SpanStatusCode.ERROR : SpanStatusCode.UNSET);
  });
}

for (const at of hostile) {
  test(`calls with a provider that throws: ${at}`, async () => {
    const { c, s } = await setup(badProviders(at));
    assert.deepEqual(await c.submit(th, "x"), { turn: turnId(1), created: true, steered: false });
    assert.equal(s.submits.length, 1);
    s.failNext("submit", new BotcoreError("busy"));
    await assert.rejects(c.submit(th, "x"), { code: "busy" });
    for await (const u of c.subscribe({ thread: th })) {
      assert.equal(u.type, "checkpoint");
      break;
    }
  });
}

// An instrumentation of HTTP goes by the active span, and names its own in the header.
test("calls over an instrumented HTTP", async () => {
  const { exporter, tracerProvider } = memory();
  const { c, s } = await setup({ tracerProvider });
  const undo = instrumentHTTP(tracerProvider.getTracer("http"));
  try {
    await below(() => c.cancelTurn(tn));
    await below(async () => {
      for await (const _ of c.subscribe({ thread: th })) break;
    });
    await until("the spans", () => exporter.getFinishedSpans().length === 4);
  } finally {
    undo();
  }
  const one = (name: string) => exporter.getFinishedSpans().find((x) => x.name === name)!;
  for (const [name, method] of [["client.cancel", "Cancel"], ["client.subscribe", "Subscribe"]] as const) {
    const request = one(`HTTP ${method}`);
    assert.equal(one(name).parentSpanContext?.spanId, remote.spanId);
    assert.equal(request.parentSpanContext?.spanId, one(name).spanContext().spanId, name);
    assert.deepEqual(s.parents(method), [header(request)]);
  }
});

test("without a tracer, botcore gets the active span, or nothing", async () => {
  const { c, s } = await setup();
  await c.cancelTurn(tn);
  await below(() => c.cancelTurn(tn));
  assert.deepEqual(s.parents("Cancel"), ["", `00-${remote.traceId}-${remote.spanId}-01`]);
});

test("each connection of a subscription is a short span", async () => {
  const { exporter, tracerProvider } = memory();
  let connections = 0;
  const { c, s } = await setup({ tracerProvider }, {
    async *subscribe() {
      const n = ++connections;
      if (n === 2) throw new BotcoreError("busy");
      yield { type: "checkpoint", cursor: `1.${n}`, live: true };
    },
  });
  await below(async () => {
    for await (const { cursor } of c.subscribe({ thread: th }) as AsyncIterable<{ cursor: string }>) {
      assert.equal(exporter.getFinishedSpans().length, connections); // none is open while the stream is
      if (cursor === "1.3") break;
    }
  });
  const spans = exporter.getFinishedSpans();
  assert.deepEqual(spans.map((x) => [x.name, x.attributes["botcore.attempt"], x.attributes["botcore.thread.id"], x.status.message]), [
    ["client.subscribe", 1, th, undefined], ["client.subscribe", 2, th, "busy"], ["client.subscribe", 3, th, undefined],
  ]);
  assert.deepEqual(s.parents("Subscribe"), spans.map(header));
});
