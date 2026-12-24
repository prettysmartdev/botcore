import assert from "node:assert/strict";
import { after, test } from "node:test";

import { Bff } from "../bff/index.js";
import type { Login } from "../bff/index.js";
import { Client } from "../client/index.js";
import type { Update as Sent } from "../client/index.js";
import type { Event as LogEvent } from "../core/index.js";
import { Server } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Feed, readEvents } from "./index.js";
import type { FeedOptions, Update } from "./index.js";

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

interface Asked {
  url: string;
  last: string | null;
}

/** Answers with one text after the other, in pieces of a size. The last one stays open. */
function backend(answers: (string | Response | Error)[], size = 1 << 20) {
  const asked: Asked[] = [];
  const fetch = async (url: string, init: RequestInit): Promise<Response> => {
    asked.push({ url, last: new Headers(init.headers).get("Last-Event-ID") });
    const next = answers.shift();
    if (next instanceof Error) throw next;
    if (next instanceof Response) return next;
    if (next === undefined) throw new Error("nobody should ask");
    const bytes = new TextEncoder().encode(next);
    const body = new ReadableStream<Uint8Array>({
      async start(controller) {
        for (let i = 0; i < bytes.length; i += size) controller.enqueue(bytes.subarray(i, i + size));
        if (answers.length > 0) return controller.close();
        init.signal?.addEventListener("abort", () => controller.error(init.signal!.reason));
      },
    });
    return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
  };
  return { asked, fetch };
}

const time = "2026-12-24T06:53:31.042Z";
const event = (id: string, seq: number, type = "x", more = "", thread = "t") =>
  `id: ${id}\nevent: ${type === "step.retried" ? "void" : "event"}\ndata: {"thread":"${thread}","seq":${seq},"turn":"u","step_key":"k","type":"${type}"${more},"time":"${time}"}\n\n`;
const stored = (id: string, seq: number, offset: number, text: string, attempt = 1) =>
  event(id, seq, "step.text", `,"data":{"attempt":${attempt},"offset":${offset},"text":"${text}"}`);
const early = (offset: number, text: string, attempt = 1) =>
  `event: text\ndata: {"thread":"t","turn":"u","step_key":"k","attempt":${attempt},"offset":${offset},"text":"${text}"}\n\n`;
const live = (id: string) => `id: ${id}\nevent: checkpoint\ndata: {"live":true}\n\n`;

/** Reads until the feed is at a cursor, and says what it had in short. */
async function read(feed: Feed, until: string): Promise<string[]> {
  const got: string[] = [];
  for await (const u of feed) {
    got.push(short(u));
    if (feed.cursor === until) return got;
  }
  return got;
}

function short(u: Update): string {
  const text = "text" in u && u.text ? ` ${u.text.attempt}:${u.text.offset}:${u.text.text}` : "";
  return u.type === "event" ? `${u.event.seq} ${u.event.type}${text}` : `${u.type}${text}`;
}

test("a feed goes on where it was, without gaps or repeats", async () => {
  const { asked, fetch } = backend([
    new Error("no network"),
    new Response("<h1>Bad gateway</h1>", { status: 502, headers: { "Content-Type": "text/html" } }),
    live("1.1") + event("1.2", 1) + early(0, "Hel") + early(3, "lo"),
    // The connection broke in the middle of an event, which doesn't count.
    live("1.2") + stored("1.3", 2, 0, "Hello, w") + "id: 1.4\nevent: event\nda",
    // It comes again from an older place, and in between a stored piece ends before the early one.
    event("1.2", 1) + stored("1.3", 2, 0, "Hello, w") + early(5, ", world") + stored("1.4", 3, 8, "orl") + early(12, "!"),
    stored("1.5", 4, 11, "d!") + event("1.6", 5, "turn.ended") + live("1.7"),
  ], 7);
  const got = await read(new Feed("/events?thread=t", { fetch, start: "beginning" }), "1.7");
  assert.deepEqual(got, [
    "checkpoint", "1 x", "text 1:0:Hel", "text 1:0:Hello",
    "checkpoint", "2 step.text 1:0:Hello, w",
    "text 1:0:Hello, world", "3 step.text", "text 1:0:Hello, world!",
    "4 step.text", "5 turn.ended", "checkpoint",
  ]);
  const first = { url: "/events?thread=t&start=beginning", last: null };
  assert.deepEqual(asked, [first, first, first, ...["1.2", "1.3", "1.4"].map((last) => ({ url: "/events?thread=t", last }))]);
});

test("text of a repeated step is void", async () => {
  const { fetch } = backend([
    early(0, "old") + event("1.2", 1, "step.retried", `,"data":{"attempt":2}`) + early(3, "er") + early(0, "new", 2) + live("1.3"),
  ]);
  assert.deepEqual(await read(new Feed("/events", { fetch }), "1.3"), [
    "text 1:0:old", "1 step.retried 2:0:", "text 2:0:new", "checkpoint",
  ]);
});

test("a page that was loaded anew reads the log and follows from its cursor", async () => {
  const page = (from: number, ...events: string[]) => {
    const json = events.map((e) => /data: (.*)/.exec(e)![1]);
    return Response.json(JSON.parse(`{"events":[${json.join(",")}],"last_seq":${from}}`));
  };
  const { asked, fetch } = backend([
    page(3, event("", 1), stored("", 2, 0, "Hel")),
    new Response("", { status: 503 }),
    page(3, stored("", 3, 3, "lo")),
    live("1.2") + stored("1.3", 2, 0, "Hel") + stored("1.4", 3, 3, "lo") + early(5, "!") + event("1.5", 4),
  ]);
  const feed = new Feed("/events", { fetch, cursor: "1.2" });
  const log = await readEvents("/threads/t/events", { fetch });
  assert.deepEqual(log[1], {
    thread: "t", seq: 2, turn: "u", stepKey: "k", type: "step.text", id: "", data: { attempt: 1, offset: 0, text: "Hel" }, time: new Date(time),
  });
  assert.deepEqual(feed.add(log).map(short), ["1 x", "2 step.text 1:0:Hel", "3 step.text 1:0:Hello"]);
  assert.deepEqual(await read(feed, "1.5"), ["checkpoint", "text 1:0:Hello!", "4 x"]);
  assert.deepEqual(asked.map((a) => a.url), [0, 2, 2].map((n) => `/threads/t/events?after=${n}`).concat("/events"));
  assert.equal(asked.at(-1)!.last, "1.2");
});

test("after a reload everything counts anew", async () => {
  const { asked, fetch } = backend([
    event("1.2", 7) + early(0, "a") + `id: 2.1\nevent: reload\ndata: {}\n\n` + event("2.2", 3) + early(1, "b"),
    live("2.3"),
  ]);
  assert.deepEqual(await read(new Feed("/events", { fetch }), "2.3"), ["7 x", "text 1:0:a", "reload", "3 x", "checkpoint"]);
  assert.equal(asked[1]!.last, "2.2");
});

test("what ends a feed", async () => {
  const gone = `event: end\ndata: {"code":"not_found","message":"there is no thread"}\n\n`;
  const json = (status: number, error: unknown) => Response.json({ error }, { status });
  for (const [answer, want] of [
    [gone, { name: "RequestError", code: "not_found", message: "there is no thread", status: 200 }],
    [`event: end\ndata: {"code":"denied","message":"there is no login","status":401}\n\n`, { code: "denied", status: 401 }],
    [json(401, { code: "denied", message: "there is no login" }), { code: "denied", status: 401 }],
    [new Response("<h1>Log in</h1>", { headers: { "Content-Type": "text/html" } }), { name: "RequestError", code: "", status: 200 }],
    [new Response("nginx", { status: 404 }), { code: "", status: 404 }],
    ["event: event\ndata: {\n\n", { name: "SyntaxError" }],
  ] as [string | Response, object][]) {
    const { fetch, asked } = backend([answer]);
    await assert.rejects(read(new Feed("/events", { fetch }), "never"), want);
    assert.equal(asked.length, 1);
  }
  await assert.rejects(readEvents("/x", { fetch: backend([json(404, { code: "not_found", message: "no" })]).fetch }), { code: "not_found" });

  const stop = new AbortController();
  const why = new Error("enough");
  const feed = new Feed("/events", { fetch: backend([live("1.1")]).fetch, signal: stop.signal });
  await assert.rejects(async () => {
    for await (const _ of feed) stop.abort(why);
  }, why);
});

test("what a reader doesn't know, and other ways to write events", async () => {
  const { asked, fetch } = backend([
    "\ufeff: hello\r\n\r\nid: 1.1\r\nevent: newer\r\ndata: x\r\ndata: y\r\n\r\n" +
      'retry: 5\rid:1.2\revent:event\rdata:{"thread":"t",\rdata: "seq":1,"type":"new.kind","more":{},"data":12345678901234567890,"time":"x"}\r\r' +
      "id: 1.3\n\n",
    live("1.4"),
  ], 3);
  assert.deepEqual(await read(new Feed("/events", { fetch }), "1.4"), ["1 new.kind", "checkpoint"]);
  assert.equal(asked[1]!.last, "1.3");
});

/** A feed that reads from a BFF on a scripted botcore, without a network in between. */
async function follow(hooks: Hooks, options: FeedOptions = {}) {
  const s = await Server.start(hooks);
  const client = new Client({ url: s.url, token: "secret" });
  closing.push(() => client.close(), () => s.close());
  const bff = new Bff({ client, login: () => ({ scope: ["acme"], verbs: ["read"] }) });
  const fetch = (url: string, init: RequestInit) => bff.handle(new Request(`http://app${url}`, init));
  return new Feed("/events", { fetch, ...options });
}

test("a feed reads what a BFF writes", async () => {
  const log: LogEvent = {
    thread: "t", seq: 1, turn: "u", stepKey: "k", type: "a", id: "m", data: { n: 2n ** 60n, s: "<\n>" }, json: `{"n": 1152921504606846976, "s": "<\\n>"}`,
    time: new Date(1_700_000_000_123),
  };
  const sent: Sent[] = [
    { type: "checkpoint", cursor: "1.1", live: false },
    { type: "event", cursor: "1.2", event: log },
    { type: "event", cursor: "1.3", event: { ...log, seq: 2, turn: "", stepKey: "", id: "", data: undefined, json: "" } },
    { type: "text", text: { thread: "t", turn: "u", stepKey: "k", attempt: 1, offset: 0, text: "a\nb" } },
    { type: "reload", cursor: "2.1" },
  ];
  const feed = await follow({ async *subscribe() { yield* sent; } });
  const got: Update[] = [];
  for await (const u of feed) {
    got.push(u);
    if (u.type === "reload") break;
  }
  const { json: _, ...event } = log;
  assert.deepEqual(got, [
    { type: "checkpoint", cursor: "1.1", live: false },
    { type: "event", cursor: "1.2", event, text: undefined },
    { type: "event", cursor: "1.3", event: { ...event, seq: 2, turn: "", stepKey: "", id: "", data: undefined }, text: undefined },
    { type: "text", cursor: "1.3", text: { thread: "t", turn: "u", stepKey: "k", attempt: 1, offset: 0, text: "a\nb" } },
    { type: "reload", cursor: "2.1" },
  ]);
});

/** A feed from a BFF whose login a test changes. */
async function withLogin() {
  const logins: { now: Login | undefined; calls: number } = { now: { scope: ["acme"], verbs: ["read"], key: "ann" }, calls: 0 };
  const s = await Server.start({
    async *subscribe(signal) {
      yield { type: "checkpoint", cursor: "1.1", live: true };
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
    },
  });
  const client = new Client({ url: s.url, token: "secret" });
  closing.push(() => client.close(), () => s.close());
  const login = () => (logins.calls++, logins.now);
  const bff = new Bff({ client, login, loginRecheck: 50 });
  const asked: (string | null)[] = [];
  const fetch = (url: string, init: RequestInit) => {
    asked.push(new Headers(init.headers).get("Last-Event-ID"));
    return bff.handle(new Request(`http://app${url}`, init));
  };
  const updates = new Feed("/events", { fetch })[Symbol.asyncIterator]();
  assert.equal((await updates.next()).value.type, "checkpoint");
  return { s, bff, logins, asked, updates };
}

test("a feed ends when the login does, and doesn't come back", async () => {
  const { logins, asked, updates } = await withLogin();
  logins.now = undefined;
  await assert.rejects(updates.next(), { name: "RequestError", code: "denied", status: 401 });
  assert.equal(asked.length, 1);
});

test("a feed whose streams were closed asks once, and the login decides", async () => {
  const { bff, logins, asked, updates } = await withLogin();
  bff.closeStreams("ann"); // the login goes on, and so does the feed
  assert.equal((await updates.next()).value.type, "checkpoint");
  assert.deepEqual(asked, [null, "1.1"]);
  logins.now = undefined;
  bff.closeStreams("ann");
  await assert.rejects(updates.next(), { name: "RequestError", code: "denied", status: 401 });
  assert.deepEqual(asked, [null, "1.1", "1.1"]);
});

test("a feed goes on under a new grant, and reloads if that has another scope", async () => {
  const { s, logins, asked, updates } = await withLogin();
  logins.now = { ...logins.now!, scope: ["acme", "eng"] };
  assert.deepEqual((await updates.next()).value, { type: "reload", cursor: "1.1" });
  assert.equal((await updates.next()).value.type, "checkpoint");
  logins.now = { ...logins.now, verbs: ["read", "write"] };
  assert.equal((await updates.next()).value.type, "checkpoint");
  assert.deepEqual(asked, [null, "1.1", "1.1"]);
  assert.deepEqual(s.headers.map((h) => h["botcore-grant"]), ["read;acme", "read;acme/eng", "read,write;acme/eng"]);
  await updates.return?.(undefined as never);
});
