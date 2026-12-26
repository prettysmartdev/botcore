import assert from "node:assert/strict";
import { once } from "node:events";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { Writable } from "node:stream";
import { after, test } from "node:test";
import type { TestContext } from "node:test";
import { setImmediate } from "node:timers/promises";

import { Client } from "../client/index.js";
import type { Grant, Selector, Update } from "../client/index.js";
import { BotcoreError } from "../core/index.js";
import type { ErrorCode, Event } from "../core/index.js";
import { plain, Server, turnId, unreachable, until } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Bff, nodeHandler } from "./index.js";
import type { Config, Login } from "./index.js";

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
  assert.equal(r.headers.get("X-Content-Type-Options"), "nosniff");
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
    turn: turnId(1), created: true, steered: true,
  });
  await answered(send("POST", "/threads/t/submit", { text: "ho" }));
  assert.deepEqual(await answered(send("POST", "/threads/t/answer", `{"turn":"u","key":"q","answer":{"b":1.50,"a":null}}`)), { accepted: true });
  assert.deepEqual(await answered(send("POST", "/threads/t/answer", { turn: "u", key: "q", answer: 1 })), { accepted: false, refusal: "answered" });
  assert.deepEqual(await answered(send("POST", "/threads/t/cancel", {})), {});
  await answered(send("POST", "/threads/t/cancel", { tree: true }));
  await answered(send("POST", "/turns/u/cancel", {}));
  assert.deepEqual(s.submits, [
    { thread: "t 1", input: [{ role: "user", text: "hi" }], key: "k", steer: true },
    { thread: "t", input: [{ role: "user", text: "ho" }], key: "", steer: false },
  ]);
  assert.deepEqual(s.answers, [{ thread: "t", turn: "u", key: "q", answer: `{"b":1.50,"a":null}` }, { thread: "t", turn: "u", key: "q", answer: "1" }]);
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

/** A request whose path nobody has resolved, as the Request of a server's own can be. */
const rawRequest = (target: string) => Object.defineProperty(new Request("http://app/"), "url", { value: `http://app${target}` });

// The same table is in the test of the BFF for Go. No thread is a 404.
test("paths are taken as they are", async () => {
  const asked: string[] = [];
  const client = {
    withGrant: () => client,
    events: async (thread: string) => (asked.push(thread), { events: [], lastSeq: 0 }),
  } as unknown as Client;
  const bff = new Bff({ client, login: () => grant, path: "/bc", logger: silent });
  const server = http.createServer(nodeHandler(bff));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => { server.closeAllConnections(); server.close(); });
  const { port } = server.address() as AddressInfo;
  const overHTTP = (path: string) =>
    new Promise<number | undefined>((resolve, reject) => {
      http.get({ port, host: "127.0.0.1", path }, (res) => { res.resume(); resolve(res.statusCode); }).once("error", reject);
    });
  const ways = { nodeHandler: overHTTP, handle: async (path: string) => (await bff.handle(rawRequest(path))).status };
  for (const [path, thread] of [
    ["/bc/threads/t/events", "t"],
    ["/bc/threads/t/events?x=/../y", "t"],
    ["/bc/threads/x/../t/events", ""],
    ["/bc/threads/./t/events", ""],
    ["/bc/threads/x/%2e%2e/t/events", ""],
    ["/bc/threads/x/%2E./t/events", ""],
    ["/bc/threads/x/.%2E/t/events", ""],
    ["/bc/threads/%2e/events", ""],
    ["/bc/threads/../events", ""],
    ["/bc/./events", ""],
    ["/bc/x/../threads/t/events", ""],
    ["/x/../bc/threads/t/events", ""],
    ["/bc/threads/t/events/..", ""],
    ["/bc/threads/t/events/.", ""],
    // Decoded once, these are ids that look odd.
    ["/bc/threads/%252e%252e/events", "%2e%2e"],
    ["/bc/threads/%252E/events", "%2E"],
    ["/bc/threads/...%2F../events", ".../.."],
    ["/bc/threads/..%2Ft/events", "../t"],
    // A backslash is no slash.
    ["/bc/threads\\t/events", ""],
    ["/bc\\threads/t/events", ""],
    ["/bc/threads/x\\..\\t/events", "x\\..\\t"],
    ["/bc/threads/..\\t/events", "..\\t"],
    ["/bc/threads/%5C..%5Ct/events", "\\..\\t"],
    // Characters that a URL shouldn't have change nothing about an escaped slash.
    ["/bc/threads/a%2Fb\\c/events", "a/b\\c"],
    ["/bc/threads/a%2Fb^/events", "a/b^"],
    // A fragment isn't part of a request.
    ["/bc/threads/a#b/events", ""],
    ["/bc/threads/t/events#x", "t"],
    ["/bc/threads/t/events#?after=x", "t"],
    ["/bc/threads/t/events?limit=0#x?after=x&;", "t"],
    ["/bc/threads//events", ""],
    ["/bc//threads/t/events", ""],
    ["//bc/threads/t/events", ""],
    ["/bc/threads/t//events", ""],
    ["/bc/threads/t/events/", ""],
  ]) {
    for (const [name, get] of Object.entries(ways)) {
      asked.length = 0;
      assert.equal(await get(path!), thread === "" ? 404 : 200, `${name}: ${path}`);
      assert.deepEqual(asked, thread === "" ? [] : [thread], `${name}: ${path}`);
    }
  }
});

// The same table is in the test of the BFF for Go. The host is app.example.com:8443, and
// https://other.example.com is allowed.
test("posts of other sites are refused", async () => {
  const absent = "-";
  const { s, bff } = await setup({}, { allowedOrigins: ["https://Other.example.com"] });
  for (const [site, origin, ok] of [
    [absent, absent, true], // no browser, or a page of the same origin in an old one
    ["same-origin", "https://app.example.com:8443", true],
    ["same-origin", "https://behind.a.proxy", true], // which changed the host
    ["none", absent, true],
    ["cross-site", "https://evil.example", false],
    ["cross-site", absent, false],
    ["cross-site", "https://app.example.com:8443", false],
    ["same-site", "https://www.example.com", false],
    ["same-site", absent, false],
    ["", absent, false],
    ["later", absent, false],
    ["Same-Origin", absent, false],
    [absent, "https://app.example.com:8443", true],
    [absent, "http://APP.example.com:8443", true], // TLS can end before the BFF
    [absent, "https://app.example.com", false],
    [absent, "https://app.example.com:8443.evil.example", false],
    [absent, "https://evil.example", false],
    [absent, "null", false],
    [absent, "app.example.com:8443", false],
    [absent, "https://", false],
    ["same-site", "https://other.example.com", true],
    ["cross-site", "https://OTHER.example.com", true],
    [absent, "https://other.example.com", true],
    [absent, "http://other.example.com", false],
    ["cross-site", "https://other.example.com:444", false],
  ] as [string, string, boolean][]) {
    for (const path of ["/threads/t/submit", "/threads/t/answer", "/threads/t/cancel", "/turns/t/cancel"]) {
      // The host is in the header behind nodeHandler, and elsewhere in the URL.
      for (const [base, host] of [["http://localhost", { Host: "app.example.com:8443" }], ["https://app.example.com:8443", {}]] as const) {
        const headers = new Headers({ Cookie: "user=1", "Content-Type": "application/json", ...host });
        if (site !== absent) headers.set("Sec-Fetch-Site", site);
        if (origin !== absent) headers.set("Origin", origin);
        const calls = s.headers.length;
        const response = bff.handle(new Request(`${base}/bc${path}`, { method: "POST", headers, body: `{"text":"x","answer":1}` }));
        if (ok) await answered(response);
        else assert.equal(await refused(response, 403, "denied"), "the request comes from another site", `${path} from ${site}, ${origin}`);
        assert.equal(s.headers.length - calls, ok ? 1 : 0, `${path} from ${site}, ${origin}`);
      }
    }
  }

  // The login isn't asked, so nobody learns whether there is one. What only reads can be asked from
  // anywhere, and a browser keeps the answer to itself.
  const { send } = await setup();
  await refused(send("POST", "/turns/u/cancel", {}, { Cookie: "", "Sec-Fetch-Site": "cross-site" }), 403, "denied");
  await answered(send("GET", "/threads/t/events", undefined, { "Sec-Fetch-Site": "cross-site" }));

  const client = new Client({ url: "http://127.0.0.1:1", token: "" });
  for (const origin of ["", "*", "null", "app.example.com", "https://", "https://a/", "https://a/b", "https://*.a", "https://u@a", "https://a:443", "http://a:80", "https://a b"]) {
    assert.throws(() => new Bff({ client, login: () => grant, allowedOrigins: [origin] }), { code: "invalid" }, origin);
  }
});

// The same table is in the test of the BFF for Go, with the same words.
test("numbers and nulls", async () => {
  const { s, send } = await setup();
  const after = "after is not a whole number from 0 to 9007199254740991";
  const limit = "limit is not a whole number from 0 to 2147483647";
  for (const [request, message] of [
    ["after=0&limit=0", ""],
    ["after=&limit=", ""],
    ["after=007", ""],
    ["after=9007199254740991", ""],
    ["after=9007199254740992", after],
    ["after=9007199254740993", after],
    ["after=9223372036854775808", after],
    ["after=99999999999999999999999", after],
    ["after=-1", after],
    ["after=%2B1", after],
    ["after=1.0", after],
    ["after=1e3", after],
    ["after=0x10", after],
    ["after=1_000", after],
    ["after=+1", after], // a space
    ["after=%D9%A1", after], // a digit, but not one of ours
    ["limit=2147483647", ""],
    ["limit=2147483648", limit],
    ["limit=99999999999999999999999", limit],
    ["limit=-1", limit],
    ["limit=x", limit],

    [`{"text":"x"}`, ""],
    [`{"text":"x","key":"","mode":""}`, ""],
    [`{"text":"x","key":null}`, "key is not a string"],
    [`{"text":"x","key":1}`, "key is not a string"],
    [`{"text":"x","key":["k"]}`, "key is not a string"],
    [`{"text":"x","key":{"k":1}}`, "key is not a string"],
    [`{"text":"x","key":false}`, "key is not a string"],
    [`{"text":"x","mode":null}`, "mode is not a string"],
    [`{"text":"x","mode":0}`, "mode is not a string"],
    [`{"text":null}`, "text is not a string"],
    [`{"text":["x"]}`, "text is not a string"],
    [`{}`, "text is missing or empty"],
    [`{"answer":null,"turn":"u","key":"q"}`, ""],
    [`{"answer":1,"turn":null,"key":"q"}`, "turn is not a string"],
    [`{"answer":1,"turn":"u","key":null}`, "key is not a string"],
    [`{"tree":null}`, "tree is true or false"],
  ] as [string, string][]) {
    const path = request.startsWith(`{"answer"`) ? "answer" : request.startsWith(`{"tree"`) ? "cancel" : "submit";
    const response = request.startsWith("{") ? send("POST", `/threads/t/${path}`, request) : send("GET", `/threads/t/events?${request}`);
    const calls = s.headers.length;
    if (message === "") await answered(response);
    else assert.equal(await refused(response, 400, "invalid"), message, request);
    assert.equal(s.headers.length - calls, message === "" ? 1 : 0, request);
  }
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

// The same table is in the test of the BFF for Go.
test("botcore's errors have a status and a message for browsers", async () => {
  const logged: unknown[] = [];
  const log = (_message: string, fields?: Record<string, unknown>) => void logged.push(fields?.error);
  const { s, send } = await setup({}, { logger: { ...silent, info: log, error: log } });
  const later = "the service is not available right now; try again later";
  for (const [status, code, message] of [
    [400, "invalid", "botcore can't take this request"],
    [403, "denied", "this login may not do that"],
    [404, "not_found", "there is no such thing, or this login may not see it"],
    [409, "has_children", "the thread has children"],
    [409, "limit_exceeded", "a limit is reached"],
    [409, "lease_lost", "this can't be done now"],
    [429, "busy", "too much is waiting; try again later"],
    [500, "internal", "internal error"],
    [503, "unavailable", later],
  ] as [number, ErrorCode, string][]) {
    // What botcore says is for the log alone.
    const secret = `the token has the scope acme and ${code}`;
    s.failNext("submit", new BotcoreError(code, secret, "a fix for developers"));
    assert.equal(await refused(send("POST", "/threads/t/submit", { text: "x" }), status, code), message);
    s.failNext("subscribe", new BotcoreError(code, secret));
    if (code !== "unavailable") assert.equal(await refused(send("GET", "/events"), status, code), message);
    assert.ok(logged.splice(0).every((err) => String(err).includes(secret)), code);
  }
  s.failNext("submit", plain, unreachable);
  assert.equal(await refused(send("POST", "/threads/t/submit", { text: "x" }), 500, "internal"), "internal error");
  assert.equal(await refused(send("POST", "/threads/t/submit", { text: "x" }), 503, "unavailable"), later);
  assert.equal(logged.length, 2);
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
    await assert.rejects(bff.client(new Request("http://app/")), /^Error: bff: login returned something that is no grant$/);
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
  assert.deepEqual(Object.fromEntries(response.headers), { "content-type": "text/event-stream", "cache-control": "no-store", "x-accel-buffering": "no", "x-content-type-options": "nosniff" });
  assert.equal(
    await response.text(),
    `id: 1.1\nevent: checkpoint\ndata: {"live":true}\n\n` +
      `event: text\ndata: {"thread":"t","turn":"u","step_key":"k","attempt":1,"offset":0,"text":"hé"}\n\n` +
      `event: end\ndata: {"code":"not_found","message":"there is no such thing, or this login may not see it","status":404}\n\n`,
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
  assert.deepEqual(await answered(post(`{"text":"hé"}`)), { turn: turnId(1), created: true, steered: false });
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

// Nobody reads the answer, but the app may count and log the status, and an error in the log would
// be a false alarm.
test("a browser that left", async (t) => {
  const givenUp = { code: "unavailable", message: "the request was given up" };
  for (const [name, inLogin, method, path, status, error] of [
    ["during the login", true, "GET", "/threads/t/events", 503, givenUp],
    ["during a stream's login", true, "GET", "/events", 503, givenUp],
    ["while botcore is asked", false, "GET", "/threads/t/events", 503, givenUp],
    ["while its body was on the way", false, "POST", "/threads/t/cancel", 400, { code: "invalid", message: "the body can't be read" }],
  ] as const) {
    await t.test(name, async () => {
      const leave = new AbortController();
      const logged: unknown[] = [];
      const log = (...args: unknown[]) => void logged.push(args);
      const { bff } = await setup(undefined, {
        logger: { debug: log, info: log, warn: log, error: log },
        login: () => {
          leave.abort();
          if (inLogin) throw new BotcoreError("unavailable", "the database was not asked");
          return grant;
        },
      });
      const body = new ReadableStream({ pull(controller) { controller.error(new Error("aborted")); } });
      const post = { headers: { "Content-Type": "application/json" }, body, duplex: "half" as const };
      const response = await bff.handle(new Request(`http://app/bc${path}`, { method, signal: leave.signal, ...(method === "POST" && post) }));
      assert.deepEqual(await answered(response, status), { error });
      assert.deepEqual(logged, []);
    });
  }
});

/** Lets everything run that waits for no timer, until something is so. */
const turns = async (what: string, ok: () => boolean) => {
  for (let i = 0; !ok(); i++) {
    assert.ok(i < 10_000, what);
    await setImmediate();
  }
};

// On a clock that the test moves, like the test for Go.
test("a browser that takes nothing can't keep its connection", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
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


const checkpoint = `id: 1.1\nevent: checkpoint\ndata: {"live":true}\n\n`;
const loggedOut = `event: end\ndata: {"code":"denied","message":"there is no login","status":401}\n\n`;
const reload = `id: 1.1\nevent: reload\ndata: {}\n\n`;
const own: Login = { scope: ["acme", "eng"], verbs: ["read", "write"], key: "ann" };

/** A BFF whose logins a test changes, on a clock that the test moves. Its streams say where they are and then nothing. */
function withLogins(t: TestContext, config: Partial<Config> = {}) {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const logins = { say: (async () => own) as (signal: AbortSignal) => Promise<Login | undefined>, calls: 0 };
  const client: Client = {
    withGrant: () => client,
    async *subscribe(_: Selector, { signal }: { signal: AbortSignal }): AsyncGenerator<Update> {
      yield { type: "checkpoint", cursor: "1.1", live: true };
      await forever(signal);
    },
  } as unknown as Client;
  const login = ({ signal }: Request) => {
    logins.calls++;
    return logins.say(signal);
  };
  const bff = new Bff({ client, login, logger: silent, heartbeat: 3_600_000, ...config });
  /** What a stream has said, and whether it is over. */
  const open = async (path = "/events") => {
    const stream = { text: "", ended: false };
    const response = await bff.handle(new Request(`http://app${path}`));
    assert.equal(response.status, 200);
    void (async () => {
      const decoder = new TextDecoder();
      for await (const chunk of response.body!) stream.text += decoder.decode(chunk);
      stream.ended = true;
    })();
    await settle();
    return stream;
  };
  const settle = async () => {
    for (let i = 0; i < 20; i++) await setImmediate();
  };
  /** Moves the clock on, a second at a time. */
  const pass = async (seconds: number) => {
    for (let i = 0; i < seconds; i++) {
      t.mock.timers.tick(1_000);
      await settle();
    }
  };
  return { bff, client, logins, open, pass, settle };
}

test("a stream ends when its login does", async (t) => {
  const { logins, open, pass } = withLogins(t);
  const stream = await open("/events?thread=t");
  await pass(300);
  assert.ok(!stream.ended && logins.calls >= 10 && logins.calls <= 12, `${logins.calls} calls`);
  logins.say = async () => undefined;
  await pass(30);
  assert.deepEqual(stream, { text: checkpoint + loggedOut, ended: true });
  const { calls } = logins;
  await pass(60);
  assert.equal(logins.calls, calls, "a stream that is over is checked");
});

for (const [name, path, now, want] of [
  ["the same in another order", "/events", { ...own, verbs: ["write", "read", "write"] }, undefined],
  ["fewer verbs", "/events", { ...own, verbs: ["read"] }, ""],
  ["more verbs", "/events", { ...own, verbs: ["read", "write", "decide"] }, ""],
  ["another scope", "/events", { ...own, scope: ["acme", "sales"] }, reload],
  ["a wider scope", "/events", { ...own, scope: ["acme"] }, reload],
  ["another scope, but its own thread", "/events?thread=t", { ...own, scope: ["acme", "sales"] }, ""],
  ["another key", "/events", { ...own, key: "bob" }, ""],
] as [string, string, Login, string | undefined][]) {
  test(`a stream whose login changes: ${name}`, async (t) => {
    const { logins, open, pass } = withLogins(t);
    const stream = await open(path);
    logins.say = async () => now;
    await pass(want === undefined ? 300 : 30);
    assert.deepEqual(stream, { text: checkpoint + (want ?? ""), ended: want !== undefined });
  });
}

for (const [name, fails] of Object.entries<(signal: AbortSignal) => Promise<Login | undefined>>({
  "any error": async () => { throw new Error("the store is down"); },
  "botcore's kind": async () => { throw new BotcoreError("denied"); },
  "no real grant": async () => ({}) as Login,
  "thrown at once": () => { throw new Error("the store is down"); },
  "too slow": (signal) => forever(signal).then(() => { throw signal.reason; }),
})) {
  test(`one login that fails ends no stream, and three in a row do: ${name}`, async (t) => {
    const { logins, open, pass } = withLogins(t);
    const stream = await open();
    await pass(30);
    // Between two checks.
    for (const { calls } = logins; logins.calls === calls; ) await pass(1);
    await pass(1);
    for (let i = 0; i < 3; i++) {
      logins.say = fails;
      await pass(60); // two checks
      logins.say = async () => own;
      await pass(30);
      assert.ok(!stream.ended, "two failures ended the stream");
    }
    logins.say = fails;
    await pass(60);
    assert.ok(!stream.ended);
    await pass(40);
    assert.deepEqual(stream, { text: checkpoint, ended: true });
  });
}

test("a login function that hangs is not called again beside itself", async (t) => {
  const { logins, open, pass } = withLogins(t);
  const stream = await open();
  const { calls } = logins;
  logins.say = () => new Promise(() => {});
  await pass(100);
  assert.equal(logins.calls, calls + 1);
  assert.deepEqual(stream, { text: checkpoint, ended: true });
});

test("without checks a stream lasts as long as its age", async (t) => {
  const { logins, open, pass } = withLogins(t, { loginRecheck: -1 });
  const stream = await open();
  await pass(599);
  assert.ok(!stream.ended);
  await pass(1);
  assert.ok(stream.ended);
  assert.equal(logins.calls, 1);
});

test("the checks of many streams are spread", async (t) => {
  const { logins, open, pass } = withLogins(t);
  for (let i = 0; i < 40; i++) await open();
  let seconds = 0;
  for (let i = 0; i < 30; i++) {
    const { calls } = logins;
    await pass(1);
    if (logins.calls > calls) seconds++;
  }
  assert.ok(seconds >= 10, `the checks came in ${seconds} seconds`);
});

test("closeStreams closes the streams of a login at once, and no others", async (t) => {
  const { bff, logins, open, settle } = withLogins(t);
  const anns = [await open(), await open("/events?thread=t")];
  logins.say = async () => ({ ...own, key: "bob" });
  const others = [await open()];
  logins.say = async () => ({ scope: own.scope, verbs: own.verbs });
  others.push(await open());
  bff.closeStreams("");
  bff.closeStreams("an");
  await settle();
  assert.ok([...anns, ...others].every((s) => !s.ended));
  bff.closeStreams("ann");
  await settle();
  for (const stream of anns) assert.deepEqual(stream, { text: checkpoint, ended: true });
  assert.ok(others.every((s) => !s.ended));
});

test("one login can't take every connection, and others don't notice", async (t) => {
  const { bff, client, logins, open, settle } = withLogins(t, { maxStreamsPerLogin: 2 });
  const as = (key: string | undefined) => void (logins.say = async () => ({ ...own, key }));
  const full = async (one = bff) => {
    const response = await one.handle(new Request("http://app/events"));
    assert.ok(response.headers.get("Retry-After"));
    assert.equal(await refused(Promise.resolve(response), 429, "busy"), "this login has too many open streams");
  };
  as("ann");
  const anns = [await open(), await open()];
  await full();
  await full(); // the refused one isn't counted
  as("bob");
  const others = [await open()];
  as(undefined); // nobody knows whose these are
  others.push(await open(), await open(), await open());
  assert.ok([...anns, ...others].every((s) => !s.ended));
  // Each that ends makes room for another.
  bff.closeStreams("ann");
  await settle();
  as("ann");
  const again = [await open(), await open()];
  await full();
  assert.ok([...again, ...others].every((s) => !s.ended));

  for (const [most, streams] of [[undefined, 100], [0, 100], [-1, 150]] as const) {
    const other = new Bff({ client, login: () => ({ ...own, key: "ann" }), logger: silent, maxStreamsPerLogin: most });
    for (let i = 0; i < streams; i++) assert.equal((await other.handle(new Request("http://app/events"))).status, 200);
    if (most !== -1) await full(other);
  }
});

// The login may have been read just before the app ended it.
test("closeStreams reaches a stream that is only opening", async (t) => {
  const { bff, logins, open } = withLogins(t);
  logins.say = async () => {
    bff.closeStreams("ann");
    return own;
  };
  assert.deepEqual(await open(), { text: "", ended: true });
});

test("a browser that takes nothing can't keep its connection after a logout", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const client: Client = {
    withGrant: () => client,
    async *subscribe(_: Selector, { signal }: { signal: AbortSignal }): AsyncGenerator<Update> {
      while (!signal.aborted) yield { type: "checkpoint", cursor: "1.1", live: true };
    },
  } as unknown as Client;
  const bff = new Bff({ client, login: () => own, logger: silent });
  const res = new Writable({ autoDestroy: false, highWaterMark: 100, write() {} });
  const req = { method: "GET", url: "/events", headersDistinct: {} };
  nodeHandler(bff)(req as unknown as http.IncomingMessage, Object.assign(res, { writeHead() {} }) as unknown as http.ServerResponse);
  await turns("a full buffer", () => res.writableNeedDrain);
  bff.closeStreams("ann");
  t.mock.timers.tick(14_999);
  assert.ok(!res.destroyed);
  t.mock.timers.tick(1);
  assert.ok(res.destroyed);
});
