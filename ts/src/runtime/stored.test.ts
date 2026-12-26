// What a step returns is what is stored of it. The test of the SDK for Go has the same cases.

import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError } from "../core/index.js";
import { Box, clock, done, longTTL, on, start, untilStopped } from "./harness.test.js";
import { StepError } from "./index.js";
import type { Effect } from "./index.js";

// If the text of a step can't be stored, the step isn't either. A once step has done its work, so
// that is what it stores and what every run gets: never a failure now and a success on a rerun.
for (const code of ["invalid", "internal", "unavailable"] as const) {
  test(`the text of a step is not stored: ${code}`, async (t) => {
    const { pass } = clock(t);
    const refusal = new BotcoreError(code, "too much text");
    const detail = "the work was done, but what came of it can't be stored: too much text";
    let calls = 0;
    const box = new Box({
      run: async (turn) => {
        const step = (effect: Effect) =>
          turn.step(effect, effect, (step) => {
            calls++;
            step.text("hello");
            step.emit("paid", "", 1);
            step.setRef("a", "b");
            step.send("mail", "", 1);
            return "paid";
          });
        for (const effect of ["pure", "idempotent"] as const) {
          await assert.rejects(step(effect), { message: `storing the text of step "${effect}": too much text` });
        }
        calls = 0;
        for (let i = 0; i < 2; i++) await assert.rejects(step("once"), { name: "StepError", detail });
        assert.equal(calls, 1);
      },
    });
    const { s, stop } = await start(box);
    s.failNext("streamText", ...Array.from({ length: 10_000 }, () => refusal));
    s.assign(on("th", 4, "turn", longTTL / 6));
    await pass("the instance to close", () => box.calls.includes("close th"));
    assert.deepEqual(s.commits, [{ turn: "turn", key: "once", result: { error: detail }, events: [], refs: {}, outbox: [] }]);
    assert.deepEqual(s.ends, [done]);
    await stop();
  });
}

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
