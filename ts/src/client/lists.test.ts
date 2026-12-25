import assert from "node:assert/strict";
import { after, test } from "node:test";

import { BotcoreError } from "../core/index.js";
import { Server, unreachable } from "../wiretest/index.js";
import { Client } from "./index.js";
import type { ConnectedRunner, ThreadSummary } from "./index.js";

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

async function setup(): Promise<{ c: Client; s: Server }> {
  const s = await Server.start();
  const c = new Client({ url: s.url, token: "secret" });
  closing.push(() => c.close(), () => s.close());
  return { c, s };
}

const at = new Date("2026-01-02T03:04:05.006Z");
const thread = (id: string, change: Partial<ThreadSummary> = {}): ThreadSummary => ({
  id, scope: ["acme"], runtime: "echo", bot: "", botVersion: 0, status: "idle", unfinishedTurns: 0, runtimeVersion: "",
  questionOpen: false, runner: "", leaseExpired: false, created: at, active: at, ...change,
});
const runner = (id: string, change: Partial<ConnectedRunner> = {}): ConnectedRunner => ({
  id, token: "", runtimes: [], tenants: [], maxThreads: 1, heldThreads: 0, connected: at, seen: at, instance: "i", protocol: "2", ...change,
});

test("list threads", async () => {
  const { c, s } = await setup();
  const full = thread("a", {
    scope: ["acme", "eng"], bot: "helper", botVersion: 3, status: "parked", unfinishedTurns: 2, runtimeVersion: "v1",
    questionOpen: true, runner: "r", leaseExpired: true, active: new Date(at.getTime() + 60_000),
  });
  s.listed.threads = [full, thread("b"), thread("c", { status: "new" as never })];
  const filter = { under: ["acme"], runtime: "echo", status: "parked", idPrefix: "a" } as const;
  s.failNext("listThreads", unreachable); // repeating it is safe
  assert.deepEqual(await c.listThreads({ ...filter, under: ["acme"] }, { limit: 1 }), { threads: [full], next: "1" });
  const last = await c.listThreads({ ...filter, under: ["acme"] }, { page: "1" });
  // The SDK doesn't know the status of the last one.
  assert.deepEqual([last.threads.map((t) => t.status), last.next], [["idle", ""], ""]);
  assert.deepEqual(s.lists, [{ filter, limit: 1, page: "" }, { filter, limit: 0, page: "1" }]);

  await assert.rejects(c.listThreads({ status: "done" as never }), { code: "invalid" });
  await assert.rejects(c.listThreads({}, { limit: 1.5 }), { code: "invalid" });
  assert.equal(s.lists.length, 2);

  const ids = [];
  for await (const { id } of c.allThreads()) ids.push(id);
  assert.deepEqual(ids, ["a", "b", "c"]);
  assert.deepEqual(s.lists.at(-1), { filter: { runtime: "", idPrefix: "" }, limit: 0, page: "2" });
  s.failNext("listThreads", new BotcoreError("denied"));
  await assert.rejects(c.allThreads().next(), { code: "denied" });
  const reason = new Error("enough");
  await assert.rejects(c.allThreads({}, { signal: AbortSignal.abort(reason) }).next(), reason);
});

test("list runners", async () => {
  const { c, s } = await setup();
  const full = runner("r", {
    token: "tok", runtimes: [{ name: "echo", version: "v1", replay: true, steer: false, park: true }], tenants: ["acme"], maxThreads: 4, heldThreads: 1,
  });
  s.listed.runners = [full, runner("s"), runner("t")];
  assert.deepEqual(await c.listRunners({ limit: 1 }), { runners: [full], next: "1" });
  const ids = [];
  for await (const { id } of c.allRunners()) ids.push(id);
  assert.deepEqual(ids, ["r", "s", "t"]);
  s.failNext("listRunners", new BotcoreError("denied"));
  await assert.rejects(c.listRunners(), { code: "denied" });
});
