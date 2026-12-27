import assert from "node:assert/strict";
import { test } from "node:test";

import { state, until } from "../wiretest/index.js";
import { Box, clock, Gate, on, start, untilStopped } from "./harness.test.js";
import { run } from "./index.js";

const finishing = (finishTimeout: number) => ({ idleTimeout: 3_600_000, finishTimeout });

// With a time to finish, a runner that stops lets a turn end by itself. It keeps its lease meanwhile,
// takes nothing new, and doesn't keep the threads that are idle.
test("a turn may finish after the stop", async (t) => {
  const ttl = 20_000;
  const { pass, wait } = clock(t);
  const [running, finish] = [new Gate(), new Gate()];
  const box = new Box({
    run: async (turn) => {
      if (turn.id !== "b1") return;
      running.open();
      await Promise.race([finish.passed(), untilStopped(turn.signal)]);
      await turn.step("k", "pure", () => 1);
    },
  });
  const { s, stop } = await start(box, { saveRefs: box.saves, end: (e) => (e.turn === "b1" ? on("busy", 1, "b2") : undefined) }, finishing(3_600_000));
  s.assign(on("idle", 1, "i1", ttl));
  await pass("a thread to be idle", () => s.ends.length === 1);
  s.assign(on("busy", 1, "b1", ttl));
  await pass("the turn to run", () => running.opened);
  let over = false;
  const stopped = stop().then(() => (over = true));
  await pass("the idle thread to go back", () => box.calls.includes("close idle"));
  await wait(2 * ttl); // for a lease that nobody renews
  assert.equal(over, false, "the runner didn't wait for its turn");
  finish.open();
  await pass("the runner to stop", () => over);
  await stopped;
  assert.deepEqual(s.ends.map((e) => [e.turn, e.status]), [["i1", "done"], ["b1", "done"]]);
  assert.equal(s.accepts.length, 2);
  assert.equal(s.saves.length, 2);
  for (const save of s.saves) assert.deepEqual([save.release, save.unstarted, save.stopped], [true, "", undefined]);
});

// One that had not begun goes back as that, although others may still finish.
test("a turn that is told to stop is handed back as stopped", async (t) => {
  for (const within of [0, 200]) {
    await t.test(`after ${within} ms`, async () => {
      const running = new Gate();
      const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal)) });
      const { s, stop } = await start(box, {}, finishing(within));
      s.assign(on("th", 1, "t1"));
      await running.passed();
      const began = performance.now();
      await stop();
      assert.ok(performance.now() - began >= within - 5);
      assert.equal(s.ends.length, 0);
      assert.deepEqual(s.saves, [{ refs: { snap: "th" }, release: true, unstarted: "", stopped: "t1" }]);
    });
  }
  await t.test("not one that had not begun", async () => {
    const [opening, opened] = [new Gate(), new Gate()];
    const box = new Box({ open: async () => (opening.open(), opened.passed()) });
    const { s, stop } = await start(box, {}, finishing(3_600_000));
    s.assign(on("th", 1, "t1"));
    await opening.passed();
    setTimeout(() => opened.open(), 100);
    await stop();
    assert.equal(s.saves.length, 1);
    assert.deepEqual([s.saves[0]!.unstarted, s.saves[0]!.stopped], ["t1", undefined]);
    assert.ok(!box.calls.includes("run t1"), "a turn began after the stop");
  });
  await t.test("not one that was cancelled", async () => {
    const running = new Gate();
    const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal)) });
    const { s, stop } = await start(box, {}, finishing(3_600_000));
    s.assign(on("th", 1, "t1"));
    await running.passed();
    s.send({ cancel: { thread: "th", turn: "t1" } });
    await until("the turn to end", () => s.ends.length === 1);
    await stop();
    assert.deepEqual(s.saves, [{ refs: { snap: "th" }, release: true, unstarted: "" }]);
  });
  await t.test("not one that fails", async () => {
    const [running, fail] = [new Gate(), new Gate()];
    const box = new Box({
      run: async () => {
        running.open();
        await fail.passed();
        throw new Error("the model didn't answer");
      },
    });
    const { s, stop } = await start(box, {}, finishing(3_600_000));
    s.assign(on("th", 1, "t1"));
    await running.passed();
    setTimeout(() => fail.open(), 100); // while the runner stops
    await stop();
    assert.deepEqual(s.ends.map((e) => e.status), ["failed"]);
    assert.deepEqual(s.saves, [{ refs: { snap: "th" }, release: true, unstarted: "" }]);
  });
  await t.test("not one that lost its lease", async () => {
    const running = new Gate();
    let lost = false;
    const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal)) });
    const { s, stop } = await start(box, { heartbeat: (leases) => leases.map((l) => state(l.thread, { lost })) }, finishing(3_600_000));
    s.assign(on("th", 1, "t1", 1_000));
    await running.passed();
    lost = true;
    await stop(); // the turn has an hour, and ends with the lease
    assert.deepEqual([s.ends, s.saves], [[], []]);
  });
});

test("a time to finish that is none", async () => {
  for (const finishTimeout of [-1, NaN]) {
    const box = new Box();
    await assert.rejects(run({ url: "http://127.0.0.1:1", token: "", runtimes: [box], finishTimeout }), { code: "invalid" });
  }
});
