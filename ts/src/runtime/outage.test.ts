// What the runner does with the end of a turn that botcore doesn't take at once. The outages are
// longer than a lease, so the clock is the test's own.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { BotcoreError } from "../core/index.js";
import type { ErrorCode } from "../core/index.js";
import { state, unreachable } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Box, Gate, longTTL, on, start, warm } from "./harness.test.js";
import type { Logger } from "./index.js";

/**
 * Replaces the clock and the timers. pass lets time go by in small steps until ok returns true, and
 * returns how much that took. In between the calls over the network get their turn.
 */
function clock(t: TestContext) {
  let time = performance.now();
  t.mock.method(performance, "now", () => time);
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const settle = async () => {
    for (let i = 0; i < 20; i++) await new Promise((resolve) => setImmediate(resolve));
  };
  const pass = async (what: string, ok: () => boolean): Promise<number> => {
    const from = time;
    for (let steps = 0; !ok(); steps++) {
      if (steps === 20_000) throw new Error(`waited in vain for ${what}`);
      time += 50;
      t.mock.timers.tick(50);
      await settle();
    }
    return time - from;
  };
  const wait = (ms: number) => ((until) => pass("the time to go by", () => time >= until))(time + ms);
  return { pass, wait };
}

function logs() {
  const errors: { message: string; turn: unknown }[] = [];
  const logger: Logger = {
    debug() {}, info() {}, warn() {}, error: (message, fields) => void errors.push({ message, turn: fields?.turn }),
  };
  return { errors, logger };
}

for (const [name, error] of [
  ["can't be reached", unreachable],
  ["is unavailable", new BotcoreError("unavailable")],
  ["is busy", new BotcoreError("busy")],
] as const) {
  test(`the end of a turn is stored after a long time in which botcore ${name}`, async (t) => {
    const { pass, wait } = clock(t);
    let down = false;
    const check = (): undefined => {
      if (down) throw error;
    };
    const box = new Box({ run: (turn) => (turn.setResult("paid"), void (down = turn.id === "t1")) });
    const { s, stop } = await start(
      box,
      { end: check, heartbeat: (leases) => (check(), leases.map((l) => state(l.thread))) },
      { ...warm, maxThreads: 1 },
    );
    s.assign(on("th", 1, "t1"));
    await pass("the first try", () => s.calls("endTurn") > 0);
    await wait(3 * longTTL);
    assert.ok(s.calls("endTurn") > 100, `it tried ${s.calls("endTurn")} times`);
    assert.equal(s.saves.length, 0, "the thread was given up");

    // The slot is not free meanwhile.
    s.assign(on("other", 1, "o1"));
    await pass("the other thread to go back", () => s.saves.length === 1);
    assert.deepEqual(s.accepts.map((a) => a.turn), ["t1"]);

    const tries = s.calls("endTurn");
    down = false;
    await pass("the end", () => s.calls("endTurn") > tries);
    await wait(longTTL);
    assert.equal(s.calls("endTurn"), tries + 1);
    assert.ok(s.ends.every((e) => e.status === "done" && e.result === `"paid"`));

    // The thread is still here, with its instance.
    s.assign(on("other", 2, "o1"));
    await pass("the other turn to run", () => box.calls.includes("run o1"));
    assert.deepEqual(box.calls.slice(0, 3), ["open th", "run t1", "pause th"]);
    const stopped = stop();
    let over = false;
    void stopped.finally(() => (over = true));
    await pass("the runner to stop", () => over);
  });
}

test("an internal error is final only after a minute", async (t) => {
  const { pass, wait } = clock(t);
  const { errors, logger } = logs();
  const box = new Box();
  let error: Error = new BotcoreError("internal");
  const { s, stop } = await start(box, { end: () => Promise.reject(error) }, { ...warm, logger });
  s.assign(on("th", 1, "t1"));
  await pass("the first try", () => s.calls("endTurn") > 0);
  await wait(50_000);
  // Once it can't be reached, nothing is known about the fault any more.
  error = unreachable;
  const tries = s.calls("endTurn");
  await pass("another error", () => s.calls("endTurn") > tries);
  error = new BotcoreError("internal");
  await wait(50_000);
  assert.equal(s.saves.length, 0);
  assert.equal(errors.length, 0);
  const more = await pass("the thread to be given up", () => s.saves.length === 1);
  assert.ok(more < 15_000, `it took ${more} ms more`);
  assert.equal(errors.length, 1);
  assert.equal(errors[0]!.turn, "t1");
  assert.equal(s.saves[0]!.unstarted, "");
  await stop();
});

// Without a release, a try that is still on its way can win.
test("the end of a turn while the runner stops", async (t) => {
  for (const [name, stored] of [["stored in time", true], ["never stored", false]] as const) {
    await t.test(name, async (t) => {
      const { pass, wait } = clock(t);
      const { errors, logger } = logs();
      const box = new Box();
      let code: ErrorCode | undefined = "unavailable";
      const end = () => {
        if (code) throw new BotcoreError(code);
        return on("th", 1, "t2");
      };
      const { s, stop } = await start(box, { end }, { ...warm, logger, pauseTimeout: 10_000 });
      s.assign(on("th", 1, "t1"));
      await pass("the first try", () => s.calls("endTurn") > 0);
      const over = new Gate();
      void stop().finally(() => over.open());
      await wait(8_000);
      assert.ok(!over.opened, "the runner didn't wait for the end of the turn");
      assert.equal(s.saves.length, 0);
      if (stored) code = undefined;
      const took = await pass("the runner to stop", () => over.opened);
      assert.ok(took < 5_000, `it took ${took} ms more`);
      assert.deepEqual(s.accepts.map((a) => a.turn), ["t1"]);
      assert.deepEqual(s.saves, stored ? [{ refs: { snap: "th" }, release: true, unstarted: "" }] : []);
      assert.deepEqual(errors.map((e) => e.turn), stored ? [] : ["t1"]);
    });
  }
});

// The lease lasts from the call that got through, not from the first one that was tried.
test("a turn that was accepted after a long time keeps its lease", async (t) => {
  const { pass, wait } = clock(t);
  let down = false;
  let accepts = false;
  const heartbeat: Hooks["heartbeat"] = (leases) => {
    if (down) throw unreachable;
    return leases.map((l) => state(l.thread));
  };
  const accept: Hooks["accept"] = ({ turn }) => {
    if (turn === "t2" && !accepts) throw unreachable;
    return { assignment: on("th", 1, turn) };
  };
  const finish = new Gate();
  const box = new Box({ run: (turn) => (turn.id === "t2" ? finish.passed() : void (down = true)) });
  const { s, stop } = await start(box, { accept, heartbeat, end: ({ turn }) => (turn === "t1" ? on("th", 1, "t2") : undefined) }, warm);
  s.assign(on("th", 1, "t1"));
  await pass("the second accept", () => s.accepts.length > 1);
  await wait(45_000);
  accepts = true;
  await pass("the second turn to run", () => box.calls.includes("run t2"));
  await wait(20_000);
  down = false;
  await wait(20_000);
  finish.open();
  await pass("its end", () => s.ends.length === 2);
  assert.equal(s.saves.length, 0);
  await stop();
});
