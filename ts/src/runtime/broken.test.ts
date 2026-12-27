// What a runtime hands over is its own code: a toJSON, a getter or an error of its own can throw
// wherever the runner looks at it. The test of the SDK for Go has the same cases.

import assert from "node:assert/strict";
import { test } from "node:test";

import { until } from "../wiretest/index.js";
import { Box, done, Gate, on, runTurn, start } from "./harness.test.js";
import { StepError } from "./index.js";
import type { Effect, Step, Turn } from "./index.js";

const fail = (what: unknown): never => {
  throw what;
};
const broken = { toJSON: () => fail(new Error("no such field")) };
const getter = { get name() { return fail(new Error("no such field")); } };
const effects: Effect[] = ["pure", "idempotent", "once"];

const unreadable = "something was thrown that can't be read as an error";
const oddErrors: [string, unknown, string][] = [
  ["whose message can't be read", Object.defineProperty(new Error(), "message", { get: () => fail("no message") }), unreadable],
  ["whose cause can't be read", Object.defineProperty(new Error("odd"), "cause", { get: () => fail("no cause") }), unreadable],
  ["whose message is no text", Object.assign(new Error(), { message: { status: 7 } }), "[object Object]"],
  ["that is no text either", Object.create(null), unreadable],
];

test("a broken value fails only its turn", async (t) => {
  const thrown = oddErrors.map(([name, what, want]) => [`an error ${name}`, () => fail(what), want] as const);
  for (const [name, run, want] of [
    ["a result", (turn: Turn) => turn.setResult(broken), "encoding the turn's result: no such field"],
    ["a getter in a result", (turn: Turn) => turn.setResult({ list: [getter] }), "encoding the turn's result: no such field"],
    ["a result that throws no error", (turn: Turn) => turn.setResult({ toJSON: () => fail(Object.create(null)) }), `encoding the turn's result: ${unreadable}`],
    ["a job", (turn: Turn) => turn.send("mail", "", broken), `encoding a job for queue "mail": no such field`],
    ...thrown,
  ] as const) {
    await t.test(name, async () => {
      const [running, finish] = [new Gate(), new Gate()];
      const box = new Box({
        run: async (turn) => {
          if (turn.id === "b1") return run(turn);
          running.open();
          await finish.passed();
        },
      });
      const { s } = await start(box);
      s.assign(on("other", 1, "o1"));
      await running.passed();
      s.assign(on("broken", 1, "b1"));
      await until("the broken turn to end", () => s.ends.length === 1);
      finish.open();
      await until("the other turn to end", () => s.ends.length === 2);
      assert.deepEqual(s.ends, [{ turn: "b1", status: "failed", error: want }, { turn: "o1", status: "done" }]);
    });
  }
});

test("a broken value fails its step", async (t) => {
  for (const [name, fn, want] of [
    ["a result", () => broken, "no such field"],
    ["a getter in a result", () => getter, "no such field"],
    ["an event", (step: Step) => step.emit("x", "", broken), `encoding event "x": no such field`],
    ["a job", (step: Step) => step.send("mail", "", getter), `encoding a job for queue "mail": no such field`],
    ["an error", () => fail(oddErrors[0]![1]), unreadable],
  ] as const) {
    await t.test(name, async () => {
      const s = await runTurn({}, async (turn) => {
        for (const effect of effects) {
          const got = await turn.step<unknown>(effect, effect, fn).then(() => assert.fail("the step succeeded"), (err: unknown) => err);
          assert.equal(got instanceof StepError, effect === "once");
          if (got instanceof StepError || name !== "an error") assert.ok((got as Error).message.includes(want), String(got));
        }
      });
      assert.equal(s.commits.length, 1);
      const { key, result } = s.commits[0]!;
      assert.ok(key === "once" && "error" in result && result.error.endsWith(want), JSON.stringify(result));
      assert.deepEqual(s.ends, [done]);
    });
  }
});

// The getters of a result can add to the turn while it is encoded.
test("a job sent by the result", async () => {
  const s = await runTurn({}, (turn) => turn.setResult({ toJSON: () => (turn.send("mail", "", 1), "sent") }));
  assert.deepEqual(s.ends, [{ ...done, result: `"sent"`, outbox: [{ queue: "mail", kind: "", data: "1" }] }]);
});
