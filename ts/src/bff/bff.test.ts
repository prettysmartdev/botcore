import assert from "node:assert/strict";
import { once } from "node:events";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { Writable } from "node:stream";
import { after, test } from "node:test";
import { setImmediate } from "node:timers/promises";

import { Client } from "../client/index.js";
import type { Grant, Selector, Update } from "../client/index.js";
import { BotcoreError } from "../core/index.js";
import type { ErrorCode, Event } from "../core/index.js";
import { plain, Server, unreachable, until } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Bff, nodeHandler } from "./index.js";
import type { Config } from "./index.js";

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

const grant: Grant = { scope: ["acme", "u 1"], verbs: ["read", "write"] };
const silent = { debug() {}, info() {}, warn() {}, error() {} };

async function setup(hooks?: Hooks, config: Partial<Config> = {}) {
  const s = await Server.start(hooks);
  const client = new Client({ url: s.url, token: "secret" });
  closing.push(() => client.close(), () => s.close());
  const bff = new Bff({ client, login: (r) => (r.headers.get("Cookie") === "user=1" ? grant : undefined), path: "/bc", logger: silent, ...config });
  const send = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
    bff.handle(new Request(`http://app/bc${path}`, {
      method,
      headers: { Cookie: "user=1", ...(body !== undefined && { "Content-Type": "application/json" }), ...headers },
      body: body === undefined ? null : typeof body === "string" ? body : JSON.stringify(body),
    }));
  return { s, bff, send };
}

async function answered(response: Response | Promise<Response>, status = 200): Promise<unknown> {
  const r = await response;
  const text = await r.text();
  assert.equal(r.status, status, text);
  assert.equal(r.headers.get("Content-Type"), "application/json");
  return text ? JSON.parse(text) : undefined;
}

const refused = async (response: Promise<Response>, status: number, code: string) => {
  const { error } = (await answered(response, status)) as { error: { code: string; message: string } };
  assert.equal(error.code, code);
  return error.message;
};

test("input goes to botcore under the grant of the login", async () => {
  const { s, send } = await setup();
  assert.deepEqual(await answered(send("POST", "/threads/t%201/submit", { text: "hi", key: "k", mode: "steer", scope: ["other"], role: "system" })), {
    turn: "turn-1", created: true, steered: true,
  });
  await answered(send("POST", "/threads/t/submit", { text: "ho" }));
  assert.deepEqual(await answered(send("POST", "/threads/t/answer", `{"turn":"u","key":"q","answer":{"b":1.50,"a":null}}`)), { accepted: true });
  assert.deepEqual(await answered(send("POST", "/threads/t/cancel", {})), {});
  await answered(send("POST", "/threads/t/cancel", { tree: true }));
  await answered(send("POST", "/turns/u/cancel", {}));
  assert.deepEqual(s.submits, [
    { thread: "t 1", input: [{ role: "user", text: "hi" }], key: "k", steer: true },
    { thread: "t", input: [{ role: "user", text: "ho" }], key: "", steer: false },
  ]);
  assert.deepEqual(s.answers, [{ thread: "t", turn: "u", key: "q", answer: `{"b":1.50,"a":null}` }]);
  assert.deepEqual(s.cancels, [["threadId", "t"], ["treeId", "t"], ["turnId", "u"]]);
  assert.ok(s.headers.every((h) => h["botcore-grant"] === "read,write;acme/u%201"));
});

test("a page of the log", async () => {
  const { s, send } = await setup();
  const event = (seq: number): Event =>
    ({ thread: "t", seq, turn: "u", stepKey: "", type: "x", id: "", data: 1, json: "1", time: new Date(0) });
  s.events = [event(1), event(2), event(3)];
  const response = await send("GET", "/threads/t/events?after=1&limit=1");
  assert.equal(await response.text(), `{"events":[{"thread":"t","seq":2,"turn":"u","type":"x","data":1,"time":"1970-01-01T00:00:00.000Z"}],"last_seq":3}`);
  await refused(send("GET", "/threads/t/events?after=-1"), 400, "invalid");
});

test("what is wrong with a request", async () => {
  const { s, send } = await setup();
  for (const [status, code, method, path, body, headers] of [
    [404, "not_found", "GET", "/threads/t"],
    [404, "not_found", "GET", "/threads//events"],
    [405, "not_found", "GET", "/threads/t/submit"],
    [401, "denied", "GET", "/events", undefined, { Cookie: "" }],
    [400, "invalid", "GET", "/threads/%zz/events"],
    [400, "invalid", "GET", "/nothing/%4", undefined, { Cookie: "" }],
    [400, "invalid", "GET", "/threads/%ff/events"],
    [400, "invalid", "GET", "/events?x=%zz"],
    [400, "invalid", "GET", "/events?thread=%ff"],
    [400, "invalid", "GET", "/events?thread=t;tree=t"],
    [400, "invalid", "GET", "/threads/t/events?after=1;"],
    [400, "invalid", "POST", "/threads/t/submit", `{"text":"\\ud83d"}`],
    [400, "invalid", "POST", "/threads/t/answer", `{"turn":"u","key":"q","answer":{"\\udf0d\\ud83c":1}}`],
    [400, "invalid", "GET", "/events?start=then"],
    [400, "invalid", "GET", "/events?under=a/%25zz"],
    [415, "invalid", "POST", "/threads/t/submit", `{"text":"x"}`, { "Content-Type": "text/plain" }],
    [415, "invalid", "POST", "/turns/u/cancel"],
    [400, "invalid", "POST", "/threads/t/submit", "{"],
    [400, "invalid", "POST", "/threads/t/submit", "[]"],
    [400, "invalid", "POST", "/threads/t/submit", {}],
    [400, "invalid", "POST", "/threads/t/submit", { text: 1 }],
    [400, "invalid", "POST", "/threads/t/submit", { text: "x", mode: "interrupt" }],
    [400, "invalid", "POST", "/threads/t/answer", { turn: "u", key: "q" }],
    [400, "invalid", "POST", "/threads/t/cancel", { tree: "yes" }],
    [413, "invalid", "POST", "/threads/t/submit", { text: "x".repeat(1 << 20) }],
  ] as [number, string, string, string, unknown?, Record<string, string>?][]) {
    await refused(send(method, path, body, headers), status, code);
  }
  assert.equal(s.headers.length, 0, "botcore was asked");
});

test("botcore's errors have a status", async () => {
  const { s, send } = await setup();
  for (const [code, status] of Object.entries({ invalid: 400, denied: 403, not_found: 404, has_children: 409, busy: 429 })) {
    s.failNext("submit", new BotcoreError(code as ErrorCode, "what", "a fix for developers"));
    assert.equal(await refused(send("POST", "/threads/t/submit", { text: "x" }), status, code), "what");
    s.failNext("subscribe", new BotcoreError(code as ErrorCode, "what"));
    assert.equal(await refused(send("GET", "/events"), status, code), "what");
  }
  s.failNext("submit", plain, unreachable);
  assert.equal(await refused(send("POST", "/threads/t/submit", { text: "x" }), 500, "internal"), "internal error");
  await refused(send("POST", "/threads/t/submit", { text: "x" }), 503, "unavailable");
});

test("whole surrogate pairs and escaped backslashes are text like any other", async () => {
  const { s, send } = await setup();
  await send("POST", "/threads/t/submit", `{"text":"\\uD83c\\uDF0d \\\\ud83d"}`);
  assert.equal(s.submits[0]!.input[0]!.text, "🌍 \\ud83d");
});

test("a login that fails or gives something odd lets nobody in", async () => {
  let fails: unknown;
  const thrower = await setup({}, { login: () => { throw fails; } });
  for (const [err, status, code, message] of [
    [new BotcoreError("denied", "your trial is over", "for developers"), 403, "denied", "your trial is over"],
    [new BotcoreError("busy"), 429, "busy", "busy"],
    [new BotcoreError("internal", "secret"), 500, "internal", "internal error"],
    [new Error("the session store is down"), 500, "internal", "internal error"],
    [new Error("reading the session", { cause: new BotcoreError("denied") }), 500, "internal", "internal error"],
    [unreachable, 500, "internal", "internal error"],
  ] as [unknown, number, string, string][]) {
    fails = err;
    assert.equal(await refused(thrower.send("GET", "/events"), status, code), message);
  }
  for (const wrong of [
    {}, { scope: "acme", verbs: ["read"] }, "read;acme", { scope: [], verbs: ["read"] }, { scope: ["acme"], verbs: [] },
    { scope: ["acme", ""], verbs: ["read"] }, { scope: ["\ud83d"], verbs: ["read"] }, { scope: [1], verbs: ["read"] }, { scope: ["acme"], verbs: ["read", "admin"] },
  ]) {
    const logged: unknown[] = [];
    const logger = { ...silent, error: (...args: unknown[]) => void logged.push(args) };
    const { s, bff, send } = await setup({}, { login: () => wrong as never, logger });
    assert.equal(await refused(send("GET", "/events"), 500, "internal"), "internal error");
    assert.equal(logged.length, 1);
    await assert.rejects(bff.client(new Request("http://app/")), /no grant/);
    assert.equal(s.headers.length, 0);
  }
});

test("the app's own endpoints get a client with the user's grant", async () => {
  const { s, bff } = await setup();
  assert.equal(await bff.client(new Request("http://app/")), undefined);
  const client = await bff.client(new Request("http://app/", { headers: { Cookie: "user=1" } }));
  await client!.create({ scope: grant.scope, runtime: "r" });
  assert.equal(s.headers[0]!["botcore-grant"], "read,write;acme/u%201");
});

const place = (cursor: string): Update => ({ type: "checkpoint", cursor, live: true });
const forever = (signal: AbortSignal) => new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));

test("a stream has what the subscription says", async () => {
  const { s, send } = await setup({
    async *subscribe() {
      yield place("1.1");
      yield { type: "text", text: { thread: "t", turn: "u", stepKey: "k", attempt: 1, offset: 0, text: "hé" } };
      throw new BotcoreError("not_found", "there is no thread");
    },
  });
  const response = await send("GET", "/events?thread=a&tree=b&under=acme%2Fu%25201&cursor=9.9&start=beginning", undefined, { "Last-Event-ID": "9.10" });
  assert.equal(response.status, 200);
  assert.deepEqual(Object.fromEntries(response.headers), { "content-type": "text/event-stream", "cache-control": "no-store", "x-accel-buffering": "no" });
  assert.equal(
    await response.text(),
    `id: 1.1\nevent: checkpoint\ndata: {"live":true}\n\n` +
      `event: text\ndata: {"thread":"t","turn":"u","step_key":"k","attempt":1,"offset":0,"text":"hé"}\n\n` +
      `event: end\ndata: {"code":"not_found","message":"there is no thread"}\n\n`,
  );
  assert.deepEqual(s.subscribes, [
    { selector: { anyOf: [{ thread: "a" }, { tree: "b" }, { under: ["acme", "u 1"] }] }, cursor: "9.10", beginning: false },
  ]);
});

test("without a selector, a stream covers the scope of the grant", async () => {
  const { s, send } = await setup({ async *subscribe() { throw new BotcoreError("denied", "no"); } });
  await refused(send("GET", "/events?start=beginning"), 403, "denied");
  await refused(send("GET", "/events?cursor=9.9"), 403, "denied");
  assert.deepEqual(s.subscribes, [
    { selector: { under: grant.scope }, cursor: "", beginning: true },
    { selector: { under: grant.scope }, cursor: "9.9", beginning: false },
  ]);
});

test("a quiet stream gets heartbeats, and ends without an error when it is old", async () => {
  let ended = false;
  const { send } = await setup(
    { async *subscribe(signal) { yield place("1.1"); await forever(signal); ended = true; } },
    { heartbeat: 50, maxStreamAge: 1500 },
  );
  const text = await (await send("GET", "/events")).text();
  assert.match(text, /^id: 1\.1\nevent: checkpoint\ndata: \{"live":true\}\n\n(: ping\n\n)+$/);
  await until("the subscription to end", () => ended);
});

test("over HTTP", async () => {
  let ended = 0;
  const { bff, s } = await setup({
    async *subscribe(signal) {
      for (let i = 1; i <= 200; i++) {
        const text = "x".repeat(10_000);
        yield { type: "text", text: { thread: "t", turn: "u", stepKey: "k", attempt: 1, offset: 0, text } };
      }
      yield place("1.2");
      await forever(signal);
      ended++;
    },
  });
  const server = http.createServer(nodeHandler(bff));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => { server.closeAllConnections(); server.close(); });
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const headers = { Cookie: "user=1", "Content-Type": "application/json" };

  const post = (body: string) => fetch(`${url}/bc/threads/t/submit`, { method: "POST", headers, body });
  assert.deepEqual(await answered(post(`{"text":"hé"}`)), { turn: "turn-1", created: true, steered: false });
  await refused(post("x".repeat(3 << 20)), 413, "invalid");
  assert.equal(s.submits[0]!.input[0]!.text, "hé");
  await refused(fetch(`${url}//127.0.0.1/bc/events`, { headers }), 404, "not_found");

  // fetch would resolve these itself.
  const raw = (path: string) =>
    new Promise<number | undefined>((resolve, reject) => {
      http.get(url, { path, headers }, (res) => { res.resume(); resolve(res.statusCode); }).once("error", reject);
    });
  assert.equal(await raw("/bc/threads/t/events?x=/../y"), 200);
  for (const path of ["/bc/threads/x/../t/events", "/bc/x/%2E./threads/t/events", "/bc/./events", "/x/../bc/events", "/bc/threads\\t/events", "/events"]) {
    assert.equal(await raw(path), 404, path);
  }
  assert.equal(await raw("/bc/x/../%zz"), 400);

  // A reader that takes its time gets everything, and one that leaves ends the subscription.
  const leave = new AbortController();
  const response = await fetch(`${url}/bc/events`, { headers, signal: leave.signal });
  let size = 0;
  for await (const chunk of response.body!) {
    size += chunk.length;
    if (size < 200_000) await new Promise((resolve) => setTimeout(resolve, 1));
    if (Buffer.from(chunk).includes("id: 1.2\n")) break;
  }
  assert.ok(size > 2_000_000);
  leave.abort();
  await until("the subscription to end", () => ended === 1);
});

// On a clock that the test moves, like the test for Go.
test("a browser that takes nothing can't keep its connection", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const turns = async (what: string, ok: () => boolean) => {
    for (let i = 0; !ok(); i++) {
      assert.ok(i < 10_000, what);
      await setImmediate();
    }
  };
  let left = 0;
  const client: Client = {
    withGrant: () => client,
    async *subscribe(_: Selector, { signal }: { signal: AbortSignal }): AsyncGenerator<Update> {
      const end = once(signal, "abort").then(() => left++);
      for (let i = 0; i < 1_000 && !signal.aborted; i++) yield { type: "checkpoint", cursor: "1.1", live: true };
      await end;
    },
  } as unknown as Client;
  const handler = nodeHandler(new Bff({ client, login: () => grant, path: "/bc", maxStreamAge: 60_000, logger: silent }));
  const connect = (takes: boolean) => {
    const res = new Writable({ autoDestroy: false, highWaterMark: 100, write: (_chunk, _encoding, done) => void (takes && done()) });
    const req = { method: "GET", url: "/bc/events", headersDistinct: {} };
    handler(req as unknown as http.IncomingMessage, Object.assign(res, { writeHead() {} }) as unknown as http.ServerResponse);
    return res;
  };
  const [stalled, reader] = [connect(false), connect(true)];
  await turns("a full buffer", () => stalled.writableNeedDrain);

  t.mock.timers.tick(60_000);
  await turns("the end of a stream that is read", () => reader.writableFinished);
  t.mock.timers.tick(14_999);
  assert.ok(!stalled.destroyed);
  t.mock.timers.tick(1);
  assert.ok(stalled.destroyed);
  assert.ok(!reader.destroyed, "the connection is there for the next request");
  await turns("the end of both subscriptions", () => left === 2);
});

test("Node's request is the context of the login", async () => {
  const s = await Server.start();
  const client = new Client({ url: s.url, token: "secret" });
  const bff = new Bff<http.IncomingMessage>({ client, login: (_, req) => (req as { session?: Grant }).session });
  const server = http.createServer((req, res) => {
    if (req.headers.cookie) Object.assign(req, { session: grant });
    nodeHandler(bff)(req, res);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => client.close(), () => s.close(), () => server.close(), () => server.closeAllConnections());
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/threads/t/events`;
  await refused(fetch(url), 401, "denied");
  await answered(fetch(url, { headers: { Cookie: "x" } }));
});

