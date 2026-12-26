// What a step returns is what is stored of it. The test of the SDK for Go has the same cases.

import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError, hasCode, TransportError } from "../core/index.js";
import type { Commit } from "../wire/index.js";
import { unreachable } from "../wiretest/index.js";
import type { Method } from "../wiretest/index.js";
import { Box, clock, done, longTTL, on, runTurn, silent, start, untilStopped } from "./harness.test.js";
import { StepError } from "./index.js";
import type { Logger, Step } from "./index.js";

/** What a step adds that adds one of everything. */
function paid(step: Step): string {
  step.text("hello");
  step.emit("paid", "", 1);
  step.setRef("a", "b");
  step.send("mail", "", 1);
  return "paid";
}

const commit = {
  turn: "turn", key: "pay", result: { value: `"paid"` },
  events: [{ type: "paid", id: "", data: "1" }], refs: { a: "b" }, outbox: [{ queue: "mail", kind: "", data: "1" }],
};

// If botcore refuses the text of a step, the step isn't stored either. A once step has done its work,
// so that is what it stores and what every run gets: never a failure now and a success on a rerun.
test("the text of a step is refused", async () => {
  const detail = "the work was done, but what came of it can't be stored: too much text";
  const s = await runTurn({ text: () => Promise.reject(new BotcoreError("invalid", "too much text")) }, async (turn) => {
    for (const effect of ["pure", "idempotent"] as const) {
      await assert.rejects(turn.step(effect, effect, paid), { message: `storing the text of step "${effect}": too much text` });
    }
    let calls = 0;
    const pay = () => turn.step("pay", "once", (step) => (calls++, paid(step)));
    for (let i = 0; i < 2; i++) await assert.rejects(pay(), { name: "StepError", detail });
    assert.equal(calls, 1);
  });
  assert.deepEqual(s.commits, [{ turn: "turn", key: "pay", result: { error: detail }, events: [], refs: {}, outbox: [] }]);
  assert.deepEqual(s.ends, [done]);
});

// Whatever passes is waited for once the work of a once step is done, for longer than a lease lasts
// too. A fault that doesn't pass costs the text and not the result.
test("a fault after the work of a once step", async (t) => {
  const internal = new BotcoreError("internal");
  const cases: [string, Method, Error, number, number][] = [
    ["one fault, text", "streamText", internal, 1, 1],
    ["one fault, result", "commitStep", internal, 1, 1],
    ["unavailable for a while, text", "streamText", new BotcoreError("unavailable"), 30, 1],
    ["unavailable for a while, result", "commitStep", new BotcoreError("unavailable"), 30, 1],
    ["no answer for a while, text", "streamText", unreachable, 30, 1],
    ["no answer for a while, result", "commitStep", unreachable, 30, 1],
    ["a lasting fault, text", "streamText", internal, 10_000, 0],
    ["unavailable for good, text", "streamText", new BotcoreError("unavailable"), 10_000, 0],
    ["no answer for good, text", "streamText", unreachable, 10_000, 0],
  ];
  for (const [name, method, fault, times, texts] of cases) {
    await t.test(name, async (t) => {
      const { pass } = clock(t);
      let calls = 0;
      const got: unknown[] = [];
      const box = new Box({
        run: async (turn) => {
          for (let i = 0; i < 2; i++) {
            got.push(await turn.step("pay", "once", (step) => (calls++, paid(step))).catch((err: unknown) => err));
          }
        },
      });
      const { s, stop } = await start(box);
      s.failNext(method, ...Array<Error>(times).fill(fault));
      s.assign(on("th", 4, "turn", longTTL / 6));
      await pass("the instance to close", () => box.calls.includes("close th"));
      assert.deepEqual([got, calls], [["paid", "paid"], 1]);
      assert.deepEqual(s.commits, [commit]);
      assert.equal(s.texts.length, texts);
      assert.deepEqual(s.ends, [done]);
      await stop();
    });
  }
});

// While the turn has to stop, the last text gets a few seconds and not a minute: the result has to be
// stored before the runner gives up. The runner says what is missing.
test("the last text of a once step while the turn stops", async (t) => {
  for (const [name, stops, hangs] of [
    ["cancelled", false, false], ["cancelled, and the call hangs", false, true],
    ["the runner stops", true, false], ["the runner stops, and the call hangs", true, true],
  ] as const) {
    await t.test(name, async (t) => {
      const { pass, wait } = clock(t);
      let got: unknown;
      const box = new Box({
        run: async (turn) => {
          got = await turn.step("pay", "once", paid).catch((err: unknown) => err);
          if (!stops) turn.signal.throwIfAborted();
        },
      });
      const errors: string[] = [];
      const logger: Logger = { ...silent, error: (message) => void errors.push(message) };
      const text = () => (hangs ? new Promise<void>(() => {}) : Promise.reject(new BotcoreError("unavailable")));
      const { s, stop } = await start(box, { text }, { logger });
      s.assign(on("th", 4, "turn"));
      await pass("the text to be sent", () => s.calls("streamText") > 0);
      await wait(10_000); // it goes on for that long, as nothing has to stop
      assert.deepEqual(s.commits, []);
      let over = false;
      if (stops) void stop().finally(() => (over = true));
      else s.cancel("th", "turn");
      const took = await pass("the end of the turn", () => s.ends.length > 0);
      assert.ok(took >= 4_000 && took <= 8_000, `the end came after ${took} ms, want about 5 s`);
      assert.equal(got, "paid");
      assert.deepEqual(s.commits, [commit]);
      assert.deepEqual(s.ends, [{ turn: "turn", status: stops ? "done" : "cancelled" }]);
      assert.deepEqual(errors, ["a step is stored without the last of its text"]);
      if (!stops) void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
    });
  }
});

// botcore has stored the result, and its answers get lost for longer than a lease lasts.
test("a stored once step without an answer", async (t) => {
  for (const [name, fails] of [["a result", false], ["a failure", true]] as const) {
    await t.test(name, async (t) => {
      const { pass } = clock(t);
      const stored: Commit[] = [];
      let got: unknown;
      const pay = () => {
        if (fails) throw new Error("card declined");
        return "paid";
      };
      const box = new Box({ run: async (turn) => void (got = await turn.step("pay", "once", pay).catch((err: unknown) => err)) });
      const { s, stop } = await start(box, {
        commit: (c) => {
          if (stored.push(c) <= 30) throw unreachable;
        },
      });
      s.assign(on("th", 4, "turn", longTTL / 6));
      await pass("the instance to close", () => box.calls.includes("close th"));
      assert.equal(stored.length, 31);
      assert.equal("error" in stored[0]!.result, fails);
      if (fails) assert.ok(got instanceof StepError, String(got));
      else assert.equal(got, "paid");
      assert.deepEqual(s.ends, [done]);
      await stop();
    });
  }
});

// What is stored of a step that couldn't reach botcore has no address in it, and neither has what the
// turn gets. So the runner's log has it, whether the failure is stored or not.
test("the address of an unreachable botcore is logged", async (t) => {
  const address = "connect ECONNREFUSED 10.1.2.3:8443";
  for (const [name, stored, broken] of [["stored", true, false], ["not stored", false, false], ["an error that breaks in the log", true, true]] as const) {
    await t.test(name, async (t) => {
      const { pass } = clock(t);
      const failure = Object.assign(new Error("asking botcore", { cause: new TransportError(address) }), { more: 1 });
      if (broken) Object.defineProperty(failure, "more", { get: () => assert.fail("not now"), enumerable: true });
      const box = new Box({ run: async (turn) => void (await turn.step("pay", "once", () => Promise.reject(failure)).catch(() => {})) });
      const said: unknown[] = [];
      const warn: Logger["warn"] = (message, fields) => {
        if (message !== "a step failed because botcore couldn't be reached") return;
        const { step, error } = fields!;
        if (error instanceof Error) JSON.stringify(error);
        said.push([step, error]);
      };
      const commit = () => (stored ? undefined : Promise.reject(new BotcoreError("internal")));
      const { s, stop } = await start(box, { commit }, { logger: { ...silent, warn } });
      s.assign(on("th", 4, "turn"));
      await pass("the turn to end", () => s.ends.length > 0);
      assert.deepEqual(s.ends, [done]);
      if (stored) assert.deepEqual(s.commits.map((c) => c.result), [{ error: "can't reach botcore" }]);
      assert.equal(said.length, 1);
      const [step, error] = said[0] as [string, unknown];
      assert.equal(step, "pay");
      if (broken) assert.equal(error, "asking botcore");
      else assert.equal(error, failure);
      await stop();
    });
  }
});

// The failure of a step can't be stored, and is a part of the turn's error then. That is stored too, so
// the address of botcore must not be in it.
test("a failure that can't be stored has no address in it", async (t) => {
  const { pass } = clock(t);
  let got: unknown;
  const box = new Box({
    run: async (turn) => {
      const fail = () => Promise.reject(new TransportError("connect ECONNREFUSED 10.1.2.3:8443"));
      await turn.step("pay", "once", fail).catch((err: unknown) => (got = err));
      throw got;
    },
  });
  const { s, stop } = await start(box, { commit: () => Promise.reject(new BotcoreError("internal")) });
  s.assign(on("th", 4, "turn"));
  await pass("the turn to end", () => s.ends.length > 0);
  assert.ok(hasCode(got, "outcome_unknown"), String(got));
  const error = s.ends[0]!.error ?? "";
  assert.ok(error.includes("can't reach botcore") && !error.includes("10.1.2.3"), error);
  await stop();
});

// The work is known to be done, so a rerun hears the same and not that nobody knows.
test("the result of a once step can't be encoded, and the turn has to stop meanwhile", async () => {
  let detail = "";
  const box = new Box({
    run: async (turn) => {
      await assert.rejects(
        turn.step("pay", "once", async (step) => {
          step.text("paid");
          s.cancel("th", "turn");
          await untilStopped(step.signal).catch(() => {});
          return NaN;
        }),
        (err) => err instanceof StepError && !!(detail = err.detail),
      );
      turn.signal.throwIfAborted();
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.match(detail, /^encoding the result of step "pay": /);
  assert.deepEqual(s.commits.map((c) => [c.key, c.result]), [["pay", { error: detail }]]);
  assert.equal(s.texts.length, 1);
  assert.deepEqual(s.ends, [{ turn: "turn", status: "cancelled" }]);
});
