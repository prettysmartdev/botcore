import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo, Socket } from "node:net";
import { after, test } from "node:test";

import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { ROOT_CONTEXT } from "@opentelemetry/api";

import { Bell, BotcoreError, hasCode, Lifetime, sleep, TransportError } from "../core/index.js";
import type { ErrorCode } from "../core/index.js";
import { SubscribeRequestSchema, SubscribeResponseSchema } from "../gen/botcore/v1/client_pb.js";
import { plain, Server, state, unreachable } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Conn } from "./index.js";
import type * as t from "./index.js";

const never = new AbortController().signal;
const lease = { thread: "th", epoch: 3n, runnerId: "r" };
const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

async function dial(hooks?: Hooks): Promise<{ s: Server; c: Conn }> {
  const s = await Server.start(hooks);
  const c = new Conn({ url: s.url, token: "secret" });
  closing.push(() => c.close(), () => s.close());
  return { s, c };
}

// The same lists are in the test of the SDK for Go.
test("URLs", async () => {
  for (const url of [
    "http://localhost:8080", "https://botcore.example.com", "https://botcore.example.com/", "http://proxy/under/a/path", "HTTP://LOCALHOST:8080", "http://[::1]:8080", "http://user:pass@botcore", "http://a:65535", "http://a:", "http://a.b-c_d./%7e<{", "http://1.2.3.4", "http://a.1b", "http://[::ffff:1.2.3.4]/",
  ]) {
    new Conn({ url, token: "" }).close();
  }
  for (const url of [
    "", "localhost", "localhost:8080", "127.0.0.1:8080", "//localhost:8080", "/botcore", "http:localhost:8080", "http://", "http:///botcore", "http://:8080", "http://a:port", "http://a:65536", "ftp://a", "unix:///tmp/botcore.sock", "tcp://localhost:8080", "postgres://localhost/botcore", "http://a?x=1", "http://a#x", "http://a b", "http://a\\b", "http://a\n", " http://a", "http://1.2.3.999", "http://1.2.3", "http://01.2.3.4", "http://1.2.3.4.", "http://0x7f.1", "http://a.0x", "http://exa<mple", "http://a^b", "http://a\u00a0", "http://a\u00e9", "http://a/\u00e9", "http://a/\x7f", "http://hos%74:1", "http://a/%zz", "http://a/%", "http://a%b@c", "http://a@b@c", "http://[::1", "http://[::1%25eth0]", "http://[1.2.3.4]", "http://[:::]", "http://[a]",
  ]) {
    assert.throws(() => new Conn({ url, token: "" }), { code: "invalid" }, url);
  }
});

test("errors are mapped", async () => {
  const { s, c } = await dial();
  const codes: ErrorCode[] = [
    "lease_lost", "parked", "busy", "denied", "not_found", "unsupported_version", "outcome_unknown", "invalid",
    "limit_exceeded", "has_children", "internal",
  ];
  for (const code of codes) {
    s.failNext("listEvents", new BotcoreError(code, "what", "how"));
    const before = s.calls("listEvents");
    await assert.rejects(c.listEvents(never, "th", 0, 0), { code, detail: "what", fix: "how", message: "what (how)" });
    assert.equal(s.calls("listEvents") - before, 1, "an error botcore reported was tried again");
  }
  s.failNext("listEvents", new BotcoreError("from the future" as ErrorCode, "what"));
  await assert.rejects(c.listEvents(never, "th", 0, 0), { code: "internal", message: "what" });
  s.failNext("listEvents", plain);
  await assert.rejects(c.listEvents(never, "th", 0, 0), { code: "internal", message: plain.message });
});

const notices = (change: Partial<t.Notices>): t.Notices => ({
  opened() {}, offer() {}, cancel() {}, wake() {}, deleted() {}, ...change,
});

test("every request has the headers", async () => {
  const { s, c } = await dial();
  const stop = new Lifetime();
  const reason = new Error("enough");
  await assert.rejects(c.work(stop.signal, { runnerId: "r", runtimes: [], maxTurns: 1 }, notices({ opened: () => stop.end(reason) })), reason);
  await c.heartbeat(never, 1000, "r", []);
  await c.deletionDone(never, "r", 1n, "a");
  assert.equal(s.headers.length, 3);
  for (const h of s.headers) {
    assert.equal(h.authorization, "Bearer secret");
    assert.equal(h["botcore-protocol-version"], "2");
    assert.match(h["content-type"]!, /proto$/);
  }
});

test("a call is repeated after transport errors", async () => {
  const { s, c } = await dial();
  s.failNext("beginStep", unreachable, new BotcoreError("unavailable"));
  const o = await c.held(lease, 5000).beginStep(never, { turn: "turn", key: "k", step: { kind: "step", effect: "pure" } });
  assert.deepEqual(o, { decision: "run", attempt: 1 });
  assert.equal(s.calls("beginStep"), 3);
  assert.deepEqual(s.leases, [lease]);
});

test("repeating has a limit", async () => {
  const c = new Conn({ url: "http://127.0.0.1:1", token: "" });
  const h = c.held(lease, 300);
  const commit = { turn: "", key: "", result: { value: "1" }, events: [], refs: {}, outbox: [] };
  const start = performance.now();
  await assert.rejects(h.commitStep(never, commit, false), TransportError);
  assert.ok(performance.now() - start < 3000);
  const cancelled = new BotcoreError("cancelled");
  await assert.rejects(h.commitStep(AbortSignal.abort(cancelled), commit, false), cancelled);
});

test("the caller's signal ends a call and the waiting between two", async () => {
  const c = new Conn({ url: "http://127.0.0.1:1", token: "" });
  const reason = new BotcoreError("cancelled");
  const lifetime = new Lifetime();
  setTimeout(() => lifetime.end(reason), 30);
  await assert.rejects(c.deletionDone(lifetime.signal, "r", 1n, "a"), reason);
});

/** A server that treats the first connection as told, and answers the second well. */
async function faulty(first: (socket: Socket, res: http.ServerResponse) => void): Promise<{ url: string; calls: () => number }> {
  let calls = 0;
  const server = http.createServer((req, res) => {
    req.resume().on("end", () => {
      if (calls++ === 0) return first(req.socket, res);
      res.writeHead(200, { "content-type": "application/proto", "content-length": 0 }).end();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => (server.closeAllConnections(), server.close()));
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, calls: () => calls };
}

for (const [name, first] of Object.entries<(socket: Socket, res: http.ServerResponse) => void>({
  "reset before the answer": (socket) => socket.resetAndDestroy(),
  "closed before the answer": (socket) => socket.end(),
  "closed in the middle of the answer": (socket, res) => {
    res.writeHead(200, { "content-type": "application/proto", "content-length": 100 });
    res.write("\x0a", () => socket.destroy());
  },
  "a proxy that finds nobody": (_, res) => void res.writeHead(503).end("no upstream"),
})) {
  test(`a broken connection is a transport error: ${name}`, async () => {
    const s = await faulty(first);
    const c = new Conn({ url: s.url, token: "" });
    closing.push(() => c.close());
    await c.deletionDone(never, "r", 1n, "a");
    assert.equal(s.calls(), 2);
  });
}

// A proxy can end a stream in many ways, as at a time limit of its own. That says nothing about
// botcore. An internal error that botcore returns is something else. The SDK for Go has the same
// test with a reset of HTTP/2, which this SDK doesn't speak.
test("a subscription goes on however its stream is cut, and ends with an internal error", async () => {
  const envelope = (flags: number, data: Uint8Array): Uint8Array => {
    const head = Buffer.alloc(5);
    head.writeUInt8(flags);
    head.writeUInt32BE(data.length, 1);
    return Buffer.concat([head, data]);
  };
  const event = (seq: number): Uint8Array =>
    envelope(0, toBinary(SubscribeResponseSchema, create(SubscribeResponseSchema, {
      cursor: `1.${seq}`, message: { case: "event", value: { threadId: "th", seq: BigInt(seq), type: "new.kind" } },
    })));
  const failure = envelope(2, Buffer.from(JSON.stringify({ error: { code: "internal", message: "a bug" } })));
  const cursors: string[] = [];
  const script: ((res: http.ServerResponse) => void)[] = [
    (res) => res.end(), // over, before anything came
    (res) => void (res.write(event(1)), res.write(event(2), () => res.socket!.resetAndDestroy())),
    (res) => void (res.write(event(3)), res.end()), // over, without a message that says so
    (res) => void (res.write(event(4)), res.end(event(5).subarray(0, 3))),
    (res) => void res.end(event(5).subarray(0, 9)),
    (res) => void (res.write(event(5)), res.end(failure)),
  ];
  const server = http.createServer(async (req, res) => {
    const body: Buffer[] = [];
    for await (const part of req) body.push(part as Buffer);
    cursors.push(fromBinary(SubscribeRequestSchema, Buffer.concat(body).subarray(5)).cursor);
    res.writeHead(200, { "content-type": "application/connect+proto" }).flushHeaders();
    script.shift()!(res);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => (server.closeAllConnections(), server.close()));
  const c = new Conn({ url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, token: "" });
  closing.push(() => c.close());
  const seqs: number[] = [];
  await assert.rejects(async () => {
    for await (const u of c.subscribe(never, { selector: { thread: "th" }, cursor: "", beginning: true }, ROOT_CONTEXT)) {
      if (u.type === "event") seqs.push(u.event.seq);
    }
  }, { code: "internal", message: "a bug" });
  assert.deepEqual(seqs, [1, 2, 3, 4, 5]);
  assert.deepEqual(cursors, ["", "", "1.2", "1.3", "1.4", "1.4"]);
});

const assignment: t.Assignment = {
  lease,
  ttl: 60_000,
  thread: { id: "th", scope: ["acme"], runtime: "rt", refs: { box: { value: "b1", seq: 5 } }, lastSeq: 9 },
  turn: { id: "t2", input: [{ role: "user", text: "hi" }] },
};
const offer: t.Offer = { lease, turn: "t2", runtime: "rt", ttl: 60_000 };

test("notices arrive in order", async () => {
  const { s, c } = await dial();
  const refs = { box: { value: "b1", seq: 5 } };
  const deletion = { id: 2n ** 60n, take: "a", thread: "th", runtime: "rt", scope: ["acme"], refs };
  s.assign({ ...assignment, ttl: 1500 });
  s.cancel("th", "turn");
  s.send({ wake: "th" });
  s.send({ deleted: deletion });
  const stop = new Lifetime();
  const got: unknown[] = [];
  await assert.rejects(
    c.work(stop.signal, { runnerId: "r", runtimes: [], maxTurns: 1 }, {
      opened: () => got.push("opened"),
      offer: (o) => got.push(o),
      cancel: (...ids) => got.push(ids),
      wake: (thread) => got.push(thread),
      deleted: (d) => (got.push(d), stop.end(new Error("enough"))),
    }),
  );
  assert.deepEqual(got, ["opened", { ...offer, ttl: 1500 }, ["th", "turn"], "th", deletion]);
});

test("the calls between turns", async () => {
  const held = state("th", { waiting: true, notRenewed: true });
  const { s, c } = await dial({ next: () => assignment, heartbeat: () => [held] });
  const h = c.held(lease, 5000);
  for (const method of ["nextTurn", "saveRefs", "deletionDone"] as const) s.failNext(method, unreachable);
  const caps = { version: "v1", replay: false, steer: false, park: true };
  assert.deepEqual(await h.nextTurn(never, { name: "rt", ...caps }), offer);
  assert.deepEqual(s.nexts, [{ name: "", ...caps }]);
  const save = { refs: { a: "1" }, release: true, unstarted: "t2" };
  await h.saveRefs(never, save);
  assert.deepEqual(s.saves, [save]);
  await c.deletionDone(never, "r", 7n, "a");
  assert.deepEqual(s.confirmed, ["7/a"]);
  assert.deepEqual(await c.heartbeat(never, 1000, "r", [lease]), [held]);
});

test("accepting a turn", async () => {
  const other = { ...offer, turn: "t3" };
  const answers: t.Accepted[] = [{ assignment }, { offer: other }, {}];
  const { s, c } = await dial({ accept: () => answers.shift()! });
  const h = c.held(lease, 5000);
  const caps = { version: "v1", replay: true, steer: false, park: false };
  const accept = async () => {
    const { sent, ...got } = await h.acceptTurn(never, "t2", { name: "rt", ...caps });
    assert.ok(sent.up > 0 && sent.day > 0);
    return got;
  };
  s.failNext("acceptTurn", unreachable, new BotcoreError("unavailable"));
  assert.deepEqual(await accept(), { assignment });
  assert.equal(s.calls("acceptTurn"), 3);
  assert.deepEqual(await accept(), { offer: other });
  assert.deepEqual(await accept(), {});
  assert.deepEqual(s.accepts[0], { turn: "t2", runtime: { name: "", ...caps } });
  s.failNext("acceptTurn", new BotcoreError("lease_lost"));
  await assert.rejects(accept(), { code: "lease_lost" });
});

// A connection that says nothing must not use up the lease in which another try would get through.
test("one attempt to end a turn takes half a lease at most", async () => {
  let calls = 0;
  const { s, c } = await dial({ end: () => (++calls === 1 ? new Promise<undefined>(() => {}) : undefined) });
  const start = performance.now();
  assert.equal(await c.held(lease, 3000).endTurn(never, { turn: "t1", status: "done" }), undefined);
  const took = performance.now() - start;
  assert.ok(took >= 1400 && took < 8000, `it took ${took} ms`);
  assert.equal(s.calls("endTurn"), 2);
});

test("text that isn't valid Unicode doesn't stop a turn from ending", async () => {
  const { s, c } = await dial();
  await c.held(lease, 5000).endTurn(never, { turn: "t", status: "failed", error: "bad \ud800 text" });
  assert.deepEqual(s.ends, [{ turn: "t", status: "failed", error: "bad \ufffd text" }]);
});

test("a lifetime ends with its first parent, for the first reason", () => {
  const [a, b] = [new Lifetime(), new Lifetime()];
  const child = new Lifetime(a.signal, b.signal, undefined);
  b.end("b");
  a.end("a");
  child.end("c");
  assert.equal(child.signal.reason, "b");
  assert.equal(new Lifetime(a.signal, b.signal).signal.reason, "a");
});

test("sleep and bell", async () => {
  await assert.rejects(sleep(10_000, AbortSignal.timeout(5)), { name: "TimeoutError" });
  const bell = new Bell();
  bell.ring();
  assert.equal(await bell.wait(never, 0), "rung");
  assert.equal(await bell.wait(never, 1), "due");
  setTimeout(() => bell.ring(), 5);
  assert.equal(await bell.wait(never, Infinity), "rung");
  assert.equal(await bell.wait(AbortSignal.abort(), 10), "ended");
  assert.ok(hasCode(new BotcoreError("busy"), "busy"));
});
