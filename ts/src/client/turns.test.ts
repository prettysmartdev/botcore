import assert from "node:assert/strict";
import { after, test } from "node:test";

import { BotcoreError } from "../core/index.js";
import { Server, unreachable } from "../wiretest/index.js";
import { Client } from "./index.js";
import type { TurnSummary } from "./index.js";

const at = new Date("2026-01-02T03:04:05.006Z");
const turn = (id: string, change: Partial<TurnSummary> = {}): TurnSummary => ({
  id, status: "queued", attempts: 0, runtimeVersion: "", questionOpen: false, created: at, started: undefined, ended: undefined, steps: [], moreSteps: "", ...change,
});

test("list turns", async () => {
  const s = await Server.start();
  const c = new Client({ url: s.url, token: "secret" });
  after(() => Promise.all([c.close(), s.close()]));
  const step = { effect: "pure", status: "done", attempts: 1, began: at } as const;
  const full = turn("c", {
    status: "parked", attempts: 2, runtimeVersion: "v1", questionOpen: true, started: new Date(at.getTime() + 1000), ended: new Date(at.getTime() + 60_000),
    steps: [{ key: "a", effect: "once", status: "unknown", attempts: 3, began: at }, { key: "b", effect: "", status: "running", attempts: 1, began: at }],
    moreSteps: "more",
  });
  const odd = turn("b", { status: "new" as never, steps: [{ key: "x", effect: "new" as never, status: "new" as never, attempts: 1, began: at }] });
  s.turns = {
    all: [full, odd, turn("a")],
    more: { more: [turn("c", { steps: [{ key: "d", ...step }], moreSteps: "last" })], last: [turn("c", { steps: [{ key: "e", ...step }] })] },
  };
  s.failNext("listTurns", unreachable); // repeating it is safe
  assert.deepEqual(await c.listTurns("t", { limit: 1 }), { turns: [full], next: "1" });
  const last = await c.listTurns("t", { page: "1" });
  // What the SDK doesn't know is empty.
  assert.deepEqual(last, { turns: [turn("b", { status: "", steps: [{ key: "x", effect: "", status: "", attempts: 1, began: at }] }), turn("a")], next: "" });
  assert.deepEqual(s.turnLists, [{ thread: "t", limit: 1, page: "" }, { thread: "t", limit: 0, page: "1" }]);
  await assert.rejects(c.listTurns("t", { limit: 1.5 }), { code: "invalid" });

  const all = [];
  for await (const { id, steps, moreSteps } of c.allTurns("t")) all.push([id, steps.map((s) => s.key).join(""), moreSteps]);
  assert.deepEqual(all, [["c", "abde", ""], ["b", "x", ""], ["a", "", ""]]);
  s.failNext("listTurns", new BotcoreError("not_found"));
  await assert.rejects(c.allTurns("t").next(), { code: "not_found" });
  const reason = new Error("enough");
  await assert.rejects(c.allTurns("t", { signal: AbortSignal.abort(reason) }).next(), reason);
});
