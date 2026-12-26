import assert from "node:assert/strict";
import { after, test } from "node:test";

import { BotcoreError } from "../core/index.js";
import type { Event } from "../core/index.js";
import { Server, threadId, turnId, unreachable } from "../wiretest/index.js";
import type { Hooks, Method } from "../wiretest/index.js";
import { Client, isRetryable, isUnreachable, Texts } from "./index.js";
import type { Grant, Selector, Update } from "./index.js";

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

async function setup(hooks?: Hooks): Promise<{ c: Client; s: Server }> {
  const s = await Server.start(hooks);
  const c = new Client({ url: s.url, token: "secret" });
  closing.push(() => c.close(), () => s.close());
  return { c, s };
}

test("create", async () => {
  const { c, s } = await setup();
  assert.equal(await c.create({ scope: ["acme", "team"], labels: { a: "b" }, runtime: "echo" }), threadId(1));
  await c.create({ scope: ["acme"], bot: "helper" });
  assert.deepEqual(s.threads, [
    { scope: ["acme", "team"], labels: { a: "b" }, runtime: "echo", bot: "" },
    { scope: ["acme"], labels: {}, runtime: "", bot: "helper" },
  ]);
  await assert.rejects(c.create({ scope: ["acme"], runtime: "a", bot: "b" } as never), { code: "invalid" });
});

test("submit", async () => {
  const { c, s } = await setup();
  const system = { role: "system", text: "be brief" };
  assert.deepEqual(await c.submit("th", "hi"), { turn: turnId(1), created: true, steered: false });
  await c.submit("th", { text: "hi", messages: [system], key: "k" });
  assert.equal((await c.submit("th", { text: "left", mode: "steer" })).steered, true);
  const user = (text: string) => ({ role: "user", text });
  assert.deepEqual(s.submits, [
    { thread: "th", input: [user("hi")], key: "", steer: false },
    { thread: "th", input: [system, user("hi")], key: "k", steer: false },
    { thread: "th", input: [user("left")], key: "", steer: true },
  ]);
  await assert.rejects(c.submit("th", { text: "x", mode: "interrupt" as never }), { code: "invalid" });
});

test("answer, cancel and delete", async () => {
  const { c, s } = await setup();
  assert.deepEqual(await c.answer("th", "turn", "k", { ok: true }), { accepted: true });
  assert.deepEqual(await c.answer("th", "turn", "k", undefined), { accepted: false, refusal: "answered" });
  await assert.rejects(c.answer("th", "turn", "k", NaN), { code: "invalid" });
  await c.cancelTurn("a");
  await c.cancelThread("b");
  await c.cancelTree("c");
  await c.delete("d");
  await c.deleteTree("e");
  assert.deepEqual(s.answers.map((a) => a.answer), [`{"ok":true}`, "null"]);
  assert.deepEqual(s.cancels, [["turnId", "a"], ["threadId", "b"], ["treeId", "c"]]);
  assert.deepEqual(s.deletes, [{ thread: "d", tree: false }, { thread: "e", tree: true }]);
  s.failNext("delete", new BotcoreError("has_children"));
  await assert.rejects(c.delete("th"), { code: "has_children" });
});

test("bots", async () => {
  const { c } = await setup();
  const bot = { name: "helper", version: 1, runtime: "echo", refs: { prompt: "p1" } };
  assert.deepEqual(await c.putBot({ name: "helper", runtime: "echo", refs: { prompt: "p1" } }), { bot, created: true });
  await c.putBot({ name: "helper", runtime: "echo" });
  assert.deepEqual(await c.getBot("helper", { version: 1 }), bot);
  assert.equal((await c.getBot("helper")).version, 2);
  await assert.rejects(c.getBot("helper", { version: 2 ** 40 }), { code: "not_found" });
  await assert.rejects(c.getBot("helper", { version: 1.5 }), { code: "invalid" });
});

test("only calls that are safe to repeat are repeated", async () => {
  const { c, s } = await setup();
  const tries = async (method: Method, call: () => Promise<unknown>) => {
    const before = s.calls(method);
    s.failNext(method, unreachable);
    const failed = await call().then(() => false, () => true);
    return [s.calls(method) - before, failed];
  };
  assert.deepEqual(await tries("createThread", () => c.create({ scope: ["a"], runtime: "r" })), [1, true]);
  assert.deepEqual(await tries("submit", () => c.submit("th", "hi")), [1, true]);
  assert.deepEqual(await tries("answer", () => c.answer("th", "turn", "k", 1)), [1, true]);
  assert.deepEqual(await tries("delete", () => c.delete("th")), [1, true]);
  assert.deepEqual(await tries("submit", () => c.submit("th", { text: "hi", key: "k" })), [2, false]);
  assert.deepEqual(await tries("cancelWork", () => c.cancelTurn("t")), [2, false]);
  assert.deepEqual(await tries("putBot", () => c.putBot({ name: "b", runtime: "r" })), [2, false]);
  assert.deepEqual(await tries("getBot", () => c.getBot("b")), [2, false]);
  assert.deepEqual(await tries("listEvents", () => c.events("th")), [2, false]);
});

const event = (seq: number, change: Partial<Event> = {}): Event => ({
  thread: "th", seq, turn: "", stepKey: "", type: "x.unknown", id: "", data: undefined, json: "", time: new Date(1_700_000_000_123), ...change,
});

test("events", async () => {
  const { c, s } = await setup();
  s.events = [event(1), event(2, { turn: "turn", stepKey: "s", id: "m1", data: { a: 1 }, json: `{"a":1}` }), event(3)];
  assert.deepEqual(await c.events("th"), { events: s.events.slice(0, 2), lastSeq: 3 });
  assert.deepEqual(await c.events("th", { after: 1, limit: 1 }), { events: s.events.slice(1, 2), lastSeq: 3 });
});

test("a call under a signal that has ended isn't sent", async () => {
  const { c, s } = await setup();
  const why = new Error("enough");
  await assert.rejects(c.submit("th", "hi", { signal: AbortSignal.abort(why) }), why);
  assert.equal(s.calls("submit"), 0);
});

test("grants", async () => {
  const { c, s } = await setup();
  const grant: Grant = { scope: ["acme", "eng"], verbs: ["read", "write"] };
  const all = new Client({ url: s.url, token: "secret", grant });
  closing.push(() => all.close());
  const other = all.withGrant({ scope: ["ü"], verbs: ["decide"] });
  for (const client of [c, c.withGrant(grant), all, other, c]) {
    await client.create({ scope: ["acme"], runtime: "echo" });
    await client.events("th");
  }
  for await (const _ of other.subscribe({ thread: "th" })) break;
  const want = [undefined, "read,write;acme/eng", "read,write;acme/eng", "decide;%C3%BC", undefined];
  assert.deepEqual(s.headers.map((h) => h["botcore-grant"]), [...want.flatMap((g) => [g, g]), "decide;%C3%BC"]);
  assert.ok(s.headers.every((h) => h.authorization === "Bearer secret"));
  // A grant that got lost must not become none.
  assert.throws(() => c.withGrant(undefined as never), { code: "invalid" });
});

/** Runs one function for each time that a reader connects, and the last one from then on. */
function scripted(...script: (() => AsyncIterable<Update>)[]): Hooks {
  return { subscribe: () => (script.length > 1 ? script.shift()! : script[0]!)() };
}

const place = (cursor: string, live = false): Update => ({ type: "checkpoint", cursor, live });
const stored = (cursor: string, seq: number): Update => ({ type: "event", cursor, event: event(seq) });

test("a subscription goes on from its last cursor, however its connection ends", async () => {
  const { c, s } = await setup(scripted(
    async function* () { throw unreachable; }, // before anything came
    async function* () { yield place("1.1"); yield stored("1.2", 1); },
    async function* () { yield place("1.2"); throw unreachable; },
    async function* () {
      yield place("1.2");
      yield { type: "newer", cursor: "1.25" } as unknown as Update;
      yield { type: "text", text: { thread: "th", turn: "u", stepKey: "k", attempt: 1, offset: 0, text: "é" } };
      yield stored("1.3", 2);
      yield { type: "reload", cursor: "2.1" };
      yield place("2.2", true);
      yield stored("2.3", 3);
    },
  ));
  const selector: Selector = { anyOf: [{ under: ["acme", "eng"] }, { tree: "root" }, { thread: "th" }] };
  const sub = c.subscribe(selector, { start: "beginning" });
  assert.equal(sub.cursor, "");
  const got: Update[] = [];
  for await (const u of sub) {
    got.push(u);
    if (u.type !== "text") assert.equal(sub.cursor, u.cursor);
    if (u.type !== "text" && u.cursor === "2.2") break;
  }
  assert.deepEqual(got, [
    place("1.1"), stored("1.2", 1), place("1.2"), place("1.2"), place("1.25"),
    { type: "text", text: { thread: "th", turn: "u", stepKey: "k", attempt: 1, offset: 0, text: "é" } },
    stored("1.3", 2), { type: "reload", cursor: "2.1" }, place("2.2", true),
  ]);
  assert.deepEqual(s.subscribes.map((r) => [r.cursor, r.beginning]), [["", true], ["", true], ["1.2", false], ["1.2", false]]);
  assert.deepEqual(s.subscribes[0]!.selector, selector);
  // Another loop goes on after the last update.
  for await (const _ of sub) break;
  assert.equal(s.subscribes.at(-1)!.cursor, "2.2");
});

// All readers of an instance that stops come to the next one at once, which can have too many
// streams for a moment.
test("a subscription goes on when botcore is busy or unavailable on a reconnect", async () => {
  const { c, s } = await setup(scripted(
    async function* () { yield stored("1.1", 1); },
    async function* () { throw new BotcoreError("busy", "too many streams"); },
    async function* () { throw new BotcoreError("unavailable", "no database"); },
    async function* () { yield stored("1.2", 2); },
  ));
  const got: Update[] = [];
  for await (const u of c.subscribe({ thread: "th" })) if (got.push(u) === 2) break;
  assert.deepEqual(got, [stored("1.1", 1), stored("1.2", 2)]);
  assert.deepEqual(s.subscribes.map((r) => r.cursor), ["", "1.1", "1.1", "1.1"]);
});

test("a refusal and the end of the signal end a subscription", async () => {
  const { c, s } = await setup();
  const drain = async (updates: AsyncIterable<Update>, each = () => {}) => {
    for await (const _ of updates) each();
  };
  s.failNext("subscribe", new BotcoreError("not_found", "there is no thread"));
  await assert.rejects(drain(c.subscribe({ thread: "th" })), { code: "not_found" });
  assert.equal(s.calls("subscribe"), 1);
  // The first call is the app's to repeat.
  s.failNext("subscribe", new BotcoreError("busy", "too many streams"));
  await assert.rejects(drain(c.subscribe({ thread: "th" })), { code: "busy" });
  assert.equal(s.calls("subscribe"), 2);

  const stop = new AbortController();
  const why = new Error("enough");
  await assert.rejects(drain(c.subscribe({ thread: "th" }, { signal: stop.signal }), () => stop.abort(why)), why);

  const nobody = new Client({ url: "http://127.0.0.1:1", token: "" });
  await assert.rejects(drain(nobody.subscribe({ thread: "th" })), isUnreachable);
});

test("botcore that can't be reached is told from one that refuses", async () => {
  const { c, s } = await setup();
  s.failNext("submit", unreachable, new BotcoreError("busy", "the queue is full"));
  const error = () => c.submit("th", "hi").then(() => assert.fail(), (err: unknown) => err);
  const [broken, refused] = [await error(), await error()];
  assert.ok(isUnreachable(broken));
  assert.ok(isUnreachable(new Error("ordering", { cause: broken })));
  assert.ok(!isUnreachable(refused));
  assert.ok(!isUnreachable(undefined));
});

// The same table is in the test of the SDK for Go.
test("which errors can go away by themselves", async () => {
  const { c, s } = await setup();
  const submit = (signal?: AbortSignal) => c.submit("th", "hi", { signal }).then(() => assert.fail(), (err: unknown) => err);
  const call = (err: Error) => (s.failNext("submit", err), submit());
  const codes = ["lease_lost", "parked", "denied", "not_found", "unsupported_version", "outcome_unknown", "invalid", "limit_exceeded", "has_children", "internal"] as const;
  // Nobody listens there.
  const nobody = new Client({ url: "http://127.0.0.1:1", token: "" });
  const refused = await nobody.submit("th", "hi").then(() => assert.fail(), (err: unknown) => err);
  assert.match(String(refused), /ECONNREFUSED/);
  const tests: [name: string, err: unknown, retryable: boolean, unreachable: boolean][] = [
    ["no error", undefined, false, false],
    ["another error", new Error("x"), false, false],
    ["the caller's own end", await submit(AbortSignal.abort()), false, false],
    ["unreachable", await call(unreachable), true, true],
    ["connection refused", refused, true, true],
    ["unavailable", await call(new BotcoreError("unavailable")), true, false],
    ["busy", await call(new BotcoreError("busy")), true, false],
  ];
  for (const code of codes) tests.push([code, await call(new BotcoreError(code)), false, false]);
  for (const [name, err, retryable, noBotcore] of tests) {
    for (const e of [err, new Error("ordering", { cause: err })]) {
      assert.equal(isRetryable(e), retryable, name);
      assert.equal(isUnreachable(e), noBotcore, name);
    }
  }
});

test("texts of a subscription", async () => {
  const text = (offset: number, piece: string): Update =>
    ({ type: "text", text: { thread: "th", turn: "", stepKey: "k", attempt: 1, offset, text: piece } });
  const { c } = await setup(scripted(async function* () { yield text(0, "a"); yield text(1, "b"); yield place("1.1"); }));
  const texts = new Texts();
  const seen = [];
  for await (const u of c.subscribe({ thread: "th" })) {
    if (u.type === "checkpoint") break;
    seen.push(texts.add(u)?.text);
  }
  assert.deepEqual(seen, ["a", "ab"]);
});

test("a page that comes again ends a list", async () => {
  // Its lists go round in a circle, and so do the steps of its turns.
  let calls = 0;
  const next = () => ["a", "b"][++calls % 2]!;
  const { c, s } = await setup();
  s.listThreads = async () => ({ threads: [], next: next() });
  s.listRunners = async () => ({ runners: [], next: next() });
  s.listTenants = async () => ({ tenants: [], next: next() });
  s.listRuntimes = async () => ({ runtimes: [], next: next() });
  s.listTurns = async () => ({ turns: [{ id: "u", status: "done", attempts: 1, runtimeVersion: "", questionOpen: false, created: new Date(0), started: undefined, ended: undefined, steps: [], moreSteps: next() }], next: "" });
  for (const list of [c.allThreads(), c.allRunners(), c.allTenants(), c.allRuntimes(), c.allTurns("t")]) {
    calls = 0;
    const read = async () => {
      for await (const _ of list as AsyncIterable<unknown>);
    };
    await assert.rejects(read(), { code: "internal" });
    assert.equal(calls, 3);
  }
});
