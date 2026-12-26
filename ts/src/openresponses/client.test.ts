import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { context, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import { decodeJSON, hasCode } from "../core/index.js";
import { normal, rounds } from "../openresponsestest/index.js";
import type { Reply } from "../openresponsestest/index.js";
import { readEvents, request } from "./client.js";
import { check } from "./config.js";
import { echo, ofType, own, run, serve, start } from "./helpers.test.js";
import { ModelCallError, openResponses } from "./index.js";
import type { Config } from "./index.js";
import { messageItem } from "./items.js";

async function* pieces(text: string, size: number): AsyncGenerator<string> {
  for (let i = 0; i < text.length; i += size) yield text.slice(i, i + size);
}

test("server-sent events, however they are cut into pieces", async () => {
  const text = ": hello\r\n\r\nevent: a\r\ndata: 1\r\ndata:2\r\n\r\nid: 5\nevent: lost\n\ndata\n\ndata: 3\n\ndata: cut off";
  for (const size of [1, 7, 1000]) {
    const got = [];
    for await (const { name, data } of readEvents(pieces(text, size))) got.push(`${name}=${data}`);
    assert.deepEqual(got, ["a=1\n2", "=", "=3"]);
  }
});

test("the request", async (t) => {
  const { endpoint } = await serve(t, rounds({ text: "ok" }));
  const agent = openResponses({
    name: "a", baseUrl: `${endpoint.url}/v1/?api-version=3`, model: "m", apiKey: "secret", instructions: "be kind",
    headers: { "X-Org": "acme" },
    tools: [{ ...echo, name: "f", description: "does f" }],
    hostedTools: [{ type: "web_search" }],
    extra: { reasoning: { effort: "low" } },
  });
  await run(await start(t, agent), "a <b>", "done");
  const [sent] = endpoint.requests;
  assert.equal(sent!.path, "/v1/responses?api-version=3");
  assert.equal(sent!.headers.authorization, "Bearer secret");
  assert.equal(sent!.headers["x-org"], "acme");
  assert.deepEqual(sent!.body, {
    include: ["reasoning.encrypted_content"],
    input: [{ content: [{ text: "a <b>", type: "input_text" }], role: "user", type: "message" }],
    instructions: "be kind",
    model: "m",
    reasoning: { effort: "low" },
    store: false,
    stream: true,
    tools: [
      { description: "does f", name: "f", parameters: { additionalProperties: false, properties: {}, type: "object" }, strict: false, type: "function" },
      { type: "web_search" },
    ],
  });
});

test("a configuration that can't work is refused", () => {
  const good: Config = { name: "a", baseUrl: "http://localhost/v1", model: "m" };
  const bad: Record<string, object> = {
    "no name": { name: "" },
    "no model": { model: "" },
    "no URL": { baseUrl: "" },
    "other scheme": { baseUrl: "ftp://x" },
    "password in the URL": { baseUrl: "http://a:b@localhost" },
    "negative limit": { maxModelCalls: -1 },
    "negative timeout": { stallTimeout: -1 },
    "bad header": { headers: { "a b": "c" } },
    "stored state": { extra: { previous_response_id: "r" } },
    store: { extra: { store: true } },
    "not JSON": { extra: { x: () => {} } },
    "no effect": { tools: [{ name: "f", run: echo.run }] },
    "no function": { tools: [{ name: "f", effect: "pure" }] },
    "same tool twice": { tools: [echo, echo] },
    "bad schema": { tools: [{ ...echo, parameters: { a: NaN } }] },
    "bad hosted tool": { hostedTools: [{ a: 1n << 70n }] },
  };
  openResponses(good);
  for (const [name, change] of Object.entries(bad)) {
    assert.throws(() => openResponses({ ...good, ...change }), (err) => hasCode(err, "invalid") && /^openresponses: /.test((err as Error).message), name);
  }
});

test("what the runtime declares", () => {
  const agent = openResponses({ name: "agent", version: "7", baseUrl: "http://localhost", model: "m" });
  assert.deepEqual([agent.name, agent.version, agent.capabilities], ["agent", "7", { replay: true, steer: true, park: true }]);
});

test("a model call that fails fails the turn, and stores nothing of it", async (t) => {
  const cases: Record<string, [Reply, string]> = {
    refused: [{ status: 429, text: "slow down" }, "openresponses: the model call failed with status 429 (invalid_request_error): slow down"],
    failed: [{ text: "half", fail: "overloaded" }, "openresponses: the model call failed (server_error): overloaded"],
    incomplete: [{ text: "half", incomplete: "max_output_tokens" }, "openresponses: the model call failed (incomplete): the model stopped early: max_output_tokens"],
    cut: [{ text: "half", cut: true }, "openresponses: reading the stream: terminated: other side closed"],
    "error event": [{ events: [`{"type":"error","code":"rate_limit","message":"later"}`] }, "openresponses: the model call failed (rate_limit): later"],
    "nested error event": [{ events: [`{"type":"error","error":{"type":"too_many","code":null,"message":"later"}}`] }, "openresponses: the model call failed (too_many): later"],
    "call without id": [{ items: [`{"type":"function_call","name":"f"}`] }, "openresponses: a function_call item has no call_id or no name"],
  };
  for (const [name, [reply, want]] of Object.entries(cases)) {
    await t.test(name, async (t) => {
      const { endpoint, agent } = await serve(t, rounds(reply));
      const th = await start(t, agent);
      assert.equal((await run(th, "go", "failed")).error, want);
      assert.deepEqual(own(th), []);
      assert.equal(endpoint.requests.length, 1, "want no silent retry");
    });
  }
});

/** Runs an endpoint that answers with a fixed body. */
async function fixed(t: TestContext, type: string, body: string, status = 200): Promise<string> {
  const server = http.createServer((_req, res) => res.writeHead(status, { "Content-Type": type }).end(body));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** Runs one turn against an endpoint that answers with a fixed body. */
async function raw(t: TestContext, type: string, body: string, status?: number) {
  const th = await start(t, openResponses({ name: "a", baseUrl: await fixed(t, type, body, status), model: "m" }));
  return { th, end: await th.wait(th.submit("go")) };
}

const sse = (event: string) => `data: ${event}\n\n`;

test("endpoints that answer in other ways", async (t) => {
  const message = `{"type":"message","id":"m","role":"assistant","content":[{"type":"output_text","text":"hi"}],"phase":"final"}`;
  for (const [name, type, body] of [
    ["plain JSON", "application/json; charset=utf-8", `{"id":"r","status":"completed","output":[${message}]}`],
    [
      "items streamed", "text/event-stream",
      sse(`{"type":"response.output_item.done","output_index":0,"item":${message}}`) + sse(`{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}`),
    ],
    ["type in event", "text/event-stream", `event: response.completed\ndata: {"response":{"output":[${message}]}}\n\n`],
  ] as const) {
    const { th, end } = await raw(t, type, body);
    assert.equal(end.result, "hi", `${name}: ${end.error}`);
    assert.match(ofType(th, "openresponses.items").join(), /"phase":"final"/);
  }
});

test("items that are streamed out of order", async (t) => {
  const item = (index: number) =>
    sse(`{"type":"response.output_item.done","output_index":${index},"item":{"type":"message","content":"${index}"}}`);
  const { end } = await raw(t, "text/event-stream", item(1) + item(0) + sse(`{"type":"response.completed","response":{}}`));
  assert.equal(end.result, "0\n\n1");
});

test("streams that say nothing useful", async (t) => {
  for (const body of [
    "",
    sse("[DONE]"),
    sse("hello"),
    sse("[]"),
    sse("1.50"),
    sse(`{"type":"response.completed"}`),
    sse(`{"type":"response.completed","response":{"output":[1.50]}}`),
    sse(`{"type":"response.output_text.delta","delta":1}`),
    sse(`{"type":"response.failed","response":{"status":"completed"}}`),
  ]) {
    const { end } = await raw(t, "text/event-stream", body);
    assert.equal(end.status, "failed", body);
    assert.match(end.error!, /^openresponses: /);
  }
});

test("errors in every shape", async (t) => {
  for (const e of [`"overloaded"`, `{"message":"overloaded"}`, `{"error":"overloaded"}`]) {
    const { end } = await raw(t, "text/event-stream", sse(`{"type":"response.failed","response":{"status":"failed","error":${e}}}`));
    assert.equal(end.error, "openresponses: the model call failed (failed): overloaded");
  }
  for (const [body, want] of [
    [" bad gateway\n", ": bad gateway"],
    [`{"error":{"code":1.50,"message":"no"}}`, " (1.50): no"],
    ["{}", ": {}"],
  ] as const) {
    const { end } = await raw(t, "text/html", body, 502);
    assert.equal(end.error, `openresponses: the model call failed with status 502${want}`);
  }
});

test("an endpoint that isn't there", async (t) => {
  const { endpoint } = await serve(t, rounds());
  const { url } = endpoint;
  endpoint.close();
  const th = await start(t, openResponses({ name: "a", baseUrl: url, model: "m" }));
  assert.match((await run(th, "go", "failed")).error!, /^openresponses: calling the model: fetch failed: .*ECONNREFUSED/);
});

test("extensions and a refusal", async (t) => {
  const { agent } = await serve(t, rounds({
    events: [`{"type":"acme:trace","n":1.50}`, `{"type":"response.in_progress"}`],
    items: [
      `{"type":"web_search_call","id":"ws","status":"completed"}`,
      `{"type":"message","id":"m","role":"assistant","content":[{"type":"refusal","refusal":"no"}]}`,
    ],
  }));
  const th = await start(t, agent);
  assert.equal((await run(th, "go", "done")).result, "no");
  assert.deepEqual(ofType(th, "x.acme:trace"), [`{"n":1.5,"type":"acme:trace"}`]);
  assert.deepEqual(ofType(th, "x.web_search_call"), [`{"id":"ws","status":"completed","type":"web_search_call"}`]);
  assert.deepEqual(ofType(th, "x.response.in_progress"), []);
  assert.deepEqual(ofType(th, "message"), [`{"refusal":"no","role":"assistant","text":""}`]);
});

const endpointAt = (baseUrl: string, config: Partial<Config> = {}) => check({ name: "a", model: "m", baseUrl, ...config }).endpoint;
const go = [messageItem({ role: "user", text: "go" })];
const never = new AbortController().signal;

test("text is passed on as it comes", async (t) => {
  for (const bare of [false, true]) {
    const { endpoint } = await serve(t, rounds({ text: "one two three", bare }));
    const got: string[] = [];
    const response = await request(endpointAt(endpoint.url), go, never, (chunk) => got.push(chunk));
    assert.deepEqual(got, ["one ", "two ", "three"]);
    assert.equal(response.output.length, 1);
  }
});

test("numbers of an item are kept as the endpoint wrote them", async (t) => {
  const item = `{"type":"acme","n":[1.50,1e2,12345678901234567890123]}`;
  const { endpoint } = await serve(t, rounds({ items: [item] }));
  const { output } = await request(endpointAt(endpoint.url), go, never, () => {});
  assert.equal(normal(output[0]), normal(decodeJSON(item)));
  assert.deepEqual((output[0] as { n: unknown[] }).n.map((n) => (n as { rawJSON: string }).rawJSON), ["1.50", "1e2", "12345678901234567890123"]);
});

/** An endpoint that sends a sign of life every so often, and never an answer. */
async function silent(t: TestContext): Promise<{ url: string; left: Promise<void> }> {
  let gone!: () => void;
  const left = new Promise<void>((resolve) => (gone = resolve));
  const server = http.createServer((_req, res) => {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write(": here\n\n");
    res.once("close", gone);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, left };
}

test("an endpoint that goes silent", async (t) => {
  const { url, left } = await silent(t);
  await assert.rejects(request(endpointAt(url, { stallTimeout: 50 }), go, never, () => {}), {
    message: "openresponses: the endpoint sent nothing for 50ms",
  });
  await left; // the connection isn't kept
});

test("a call that is told to stop", async (t) => {
  const { url, left } = await silent(t);
  const stop = new AbortController();
  const call = request(endpointAt(url, { stallTimeout: Infinity }), go, stop.signal, () => {});
  setTimeout(() => stop.abort(new Error("enough")), 50);
  await assert.rejects(call, { message: "enough" });
  await left;
});

test("a fetch of the caller's own", async (t) => {
  const { endpoint } = await serve(t, rounds({ text: "ok" }));
  let calls = 0;
  const own: typeof fetch = (input, init) => (calls++ === 0 ? Promise.resolve(new Response("later", { status: 429 })) : fetch(input, init));
  const retrying: typeof fetch = async (input, init) => {
    const res = await own(input, init);
    return res.status === 429 ? own(input, init) : res;
  };
  const response = await request(endpointAt(endpoint.url, { fetch: retrying }), go, never, () => {});
  assert.equal(response.output.length, 1);
  assert.equal(calls, 2);
});

test("ModelCallError says what the endpoint said", async (t) => {
  const { endpoint } = await serve(t, rounds({ status: 429, text: "slow down" }));
  await assert.rejects(request(endpointAt(endpoint.url), go, never, () => {}), (err) => {
    assert.ok(err instanceof ModelCallError);
    assert.deepEqual([err.status, err.type, err.code, err.param, err.detail], [429, "invalid_request_error", "", "", "slow down"]);
    return true;
  });
});

test("the model is called in the span of its step", async (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const exporter = new InMemorySpanExporter();
  trace.setGlobalTracerProvider(new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] }));
  t.after(() => (trace.disable(), context.disable()));
  const during: (string | undefined)[] = [];
  const { agent } = await serve(t, rounds({ text: "ok" }), {
    fetch: (input, init) => {
      during.push(trace.getSpanContext(context.active())?.spanId);
      return fetch(input, init);
    },
  });
  await run(await start(t, agent), "hi", "done");
  const steps = exporter.getFinishedSpans().filter((s) => s.name === "step").map((s) => s.spanContext().spanId);
  assert.equal(during.length, 1);
  assert.ok(steps.includes(during[0]!), "the call is in no step");
});
