// How the stand-in hands turns over, call by call, as a real botcore does.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import type * as core from "../core/index.js";
import type * as t from "../wire/index.js";
import type { Notice } from "../wiretest/index.js";
import { Botcore } from "./botcore.js";

/** A stand-in with one runner that has dialled in, and what the runner is sent. */
async function setUp(c: TestContext, replay = false) {
  const b = new Botcore("agent", { scope: [], refs: {}, askLimit: 1000 });
  const runtime: core.RuntimeInfo = { name: "agent", version: "1", replay, steer: false, park: false };
  const dial = async (id: string, info = runtime) => {
    b.addRunner(id);
    const stop = new AbortController();
    const stream = b.work(stop.signal, { runnerId: id, maxTurns: 1, runtimes: [info] })[Symbol.asyncIterator]();
    c.after(() => stop.abort());
    const read = async (): Promise<Notice> => (await stream.next()).value as Notice;
    assert.deepEqual(await read(), {});
    const first = read(); // the runner counts as connected once it reads on
    let used = false;
    return () => (used ? read() : ((used = true), first));
  };
  c.after(() => b.close());
  return { b, runtime, dial, read: await dial("r1") };
}

const input = [{ role: "user", text: "go" }];
const types = (b: Botcore) => b.events.map((e) => `${e.turn} ${e.type}`);

test("an offer starts nothing, and only what was accepted can run", async (c) => {
  const { b, runtime, read } = await setUp(c);
  const turn = b.submit(input);
  const { offer } = await read();
  const { lease } = offer!;
  assert.deepEqual({ ...offer, ttl: 0 }, { lease: { thread: "thread-1", epoch: 1n, runnerId: "r1" }, turn, runtime: "agent", ttl: 0 });
  assert.deepEqual(b.events, []);
  assert.equal(b.turn(turn)!.attempts, 0);
  // Nobody waits for ever for the runner.
  const beat = async () => (({ lost, notRenewed }) => ({ lost, notRenewed }))((await b.heartbeat([lease]))[0]!);
  assert.deepEqual(await beat(), { lost: false, notRenewed: true });

  const begin: t.Begin = { turn, key: "k", step: { kind: "step", effect: "pure" } };
  await assert.rejects(b.beginStep(lease, begin), { code: "invalid" });
  await assert.rejects(b.endTurn(lease, { turn, status: "done" }), { code: "invalid" });
  assert.deepEqual(b.events, []);

  const { assignment } = await b.acceptTurn(lease, { turn, runtime });
  assert.deepEqual(assignment!.turn, { id: turn, input });
  // A repeat, because the answer was lost.
  assert.deepEqual((await b.acceptTurn(lease, { turn, runtime })).assignment!.turn, { id: turn, input });
  assert.deepEqual(types(b), ["turn-1 turn.started"]);
  assert.equal(b.turn(turn)!.attempts, 1);
  assert.deepEqual(await beat(), { lost: false, notRenewed: false });
  assert.deepEqual(await b.beginStep(lease, begin), { decision: "run", attempt: 1 });
  assert.equal(await b.endTurn(lease, { turn, status: "done" }), undefined);
  assert.deepEqual(await beat(), { lost: false, notRenewed: false });
  await assert.rejects(b.listEvents(lease, "thread-1", -1, 0), { code: "invalid" });
});

test("the next turn of a warm thread is offered too", async (c) => {
  const { b, runtime, read } = await setUp(c);
  const [first, second] = [b.submit(input), b.submit(input)];
  const { lease } = (await read()).offer!;
  await b.acceptTurn(lease, { turn: first, runtime });
  assert.equal((await b.endTurn(lease, { turn: first, status: "done" }))?.turn, second);
  // Repeats change nothing, and neither does a request that wasn't needed.
  assert.equal((await b.endTurn(lease, { turn: first, status: "done" }))?.turn, second);
  assert.equal((await b.nextTurn(lease, runtime))?.turn, second);
  assert.deepEqual(types(b), ["turn-1 turn.started", "turn-1 turn.ended"]);
  assert.equal((await b.heartbeat([lease]))[0]!.waiting, true);
  await assert.rejects(b.endTurn(lease, { turn: second, status: "done" }), { code: "invalid" });

  await b.acceptTurn(lease, { turn: second, runtime });
  assert.equal((await b.heartbeat([lease]))[0]!.waiting, false);
  // These arrive late.
  assert.equal(await b.endTurn(lease, { turn: first, status: "done" }), undefined);
  assert.equal(await b.nextTurn(lease, runtime), undefined);
  assert.deepEqual(await b.acceptTurn(lease, { turn: first, runtime }), {});
  await b.endTurn(lease, { turn: second, status: "done" });
  assert.deepEqual(types(b).slice(2), ["turn-2 turn.started", "turn-2 turn.ended"]);

  const third = b.submit(input);
  assert.deepEqual(await read(), { wake: "thread-1" });
  assert.equal((await b.nextTurn(lease, runtime))?.turn, third);
});

test("a turn that was cancelled after it was offered", async (c) => {
  const { b, runtime, read } = await setUp(c);
  const [first, second] = [b.submit(input), b.submit(input)];
  const { lease } = (await read()).offer!;
  b.cancel(first);
  const got = await b.acceptTurn(lease, { turn: first, runtime });
  assert.deepEqual([got.assignment, got.offer?.turn], [undefined, second]);
  b.cancel(second);
  assert.deepEqual(await b.acceptTurn(lease, { turn: second, runtime }), {});
  assert.deepEqual(types(b), ["turn-1 turn.ended", "turn-2 turn.ended"]);
});

test("a thread that is given back counts only a turn that was accepted", async (c) => {
  const { b, runtime, read, dial } = await setUp(c);
  const turn = b.submit(input);
  let { lease } = (await read()).offer!;
  const release = { refs: {}, release: true, unstarted: "" };
  await b.saveRefs(lease, release); // not accepted
  await assert.rejects(b.acceptTurn(lease, { turn, runtime }), { code: "lease_lost" });
  ({ lease } = (await read()).offer!);
  assert.equal(lease.epoch, 2n);
  await b.saveRefs(lease, { ...release, unstarted: turn }); // maybe accepted, and it wasn't
  assert.deepEqual(b.events, []);

  ({ lease } = (await read()).offer!);
  await b.acceptTurn(lease, { turn, runtime });
  await b.saveRefs(lease, { ...release, unstarted: turn }); // accepted, and it never began
  assert.deepEqual(types(b), ["turn-1 turn.started", "turn-1 turn.requeued"]);
  assert.equal(b.turn(turn)!.attempts, 0);

  ({ lease } = (await read()).offer!);
  await b.acceptTurn(lease, { turn, runtime });
  await dial("r2");
  b.retire("r1", true); // the runner is lost, and its runtime can't replay
  assert.match(b.turn(turn)!.end!.error!, /can't replay/);
});

test("a lost turn that can replay runs again once it is accepted", async (c) => {
  const { b, runtime, read, dial } = await setUp(c, true);
  const turn = b.submit(input);
  const { lease } = (await read()).offer!;
  await b.acceptTurn(lease, { turn, runtime });
  const next = await dial("r2");
  b.retire("r1", true);
  const again = (await next()).offer!;
  assert.equal(b.turn(turn)!.attempts, 1);
  // It still counts as running, but not under this lease.
  await assert.rejects(b.endTurn(again.lease, { turn, status: "done" }), { code: "invalid" });
  // The new runner stops before it accepts. That takes nothing back from the first run.
  await b.saveRefs(again.lease, { refs: {}, release: true, unstarted: turn, stopped: turn });
  assert.equal(b.turn(turn)!.attempts, 1);
  const last = (await next()).offer!;
  await b.acceptTurn(last.lease, { turn, runtime });
  assert.equal(b.turn(turn)!.attempts, 2);
  assert.deepEqual(types(b), ["turn-1 turn.started", "turn-1 turn.started"]);
  // This one stops while the turn runs, and says so.
  await b.saveRefs(last.lease, { refs: {}, release: true, unstarted: "", stopped: turn });
  assert.equal(b.turn(turn)!.attempts, 1);
  for (let stopped = 2; stopped <= 12; stopped++) {
    const { lease } = (await next()).offer!;
    await b.acceptTurn(lease, { turn, runtime });
    assert.equal(b.turn(turn)!.attempts, 2 + Math.max(0, stopped - 11), `before stop ${stopped}`);
    await b.saveRefs(lease, { refs: {}, release: true, unstarted: "", stopped: turn });
  }
});

test("a turn that is handed back before it begins counts as an attempt only after ten times", async (c) => {
  for (const steps of [0, 1]) {
    const { b, runtime, read } = await setUp(c, true);
    const turn = b.submit(input);
    for (let back = 0; back < 13; back++) {
      const { lease } = (await read()).offer!;
      await b.acceptTurn(lease, { turn, runtime });
      assert.equal(b.turn(turn)!.attempts, Math.max(1, back - 9), `with ${steps} steps, after ${back} returns`);
      const ran = back < steps;
      if (ran) await b.beginStep(lease, { turn, key: "k", step: { kind: "step", effect: "pure" } });
      await b.saveRefs(lease, { refs: {}, release: true, unstarted: ran ? "" : turn, stopped: ran ? turn : "" });
    }
  }
});

// It is still the running one, so input goes to it, as with botcore.
test("a turn that has lost its runner can be steered", async (c) => {
  const { b, runtime, dial } = await setUp(c, true);
  await dial("r2", { ...runtime, steer: true, version: "2" });
  b.retire("r1", false);
  const turn = b.submit(input);
  const lease = { thread: "thread-1", epoch: 1n, runnerId: "r2" };
  await b.acceptTurn(lease, { turn, runtime: { ...runtime, steer: true, version: "2" } });
  b.retire("r2", true);
  assert.deepEqual(b.steer(input), { turn, steered: true });
});
