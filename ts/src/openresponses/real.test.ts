// The runtime against a real Open Responses endpoint, on the stand-in for botcore. It does what
// TestRealEndpoint in sdk/openresponses/real_test.go does, and is told the endpoint by the same
// variables. Without them it is skipped. The first one is the switch, which only `make test-real`
// sets, so that the others can stay in a shell without a cost:
//
//   BOTCORE_TEST_REAL                      1
//   BOTCORE_TEST_REAL_OPENRESPONSES        the endpoint without its last part, /responses
//   BOTCORE_TEST_REAL_OPENRESPONSES_MODEL  the model, which has to be able to call tools
//   BOTCORE_TEST_REAL_OPENRESPONSES_KEY    the key, for an endpoint that needs one
//
// After `make build`, from ts/:
//
//   BOTCORE_TEST_REAL=1 node --test --test-reporter=spec dist/openresponses/real.test.js
//
// A failure can also be the model's: the output has every event of the thread.

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import type { Event } from "../core/index.js";
import type { Runtime } from "../runtime/index.js";
import type { End, TestThread } from "../runtimetest/index.js";
import { ofType, run, start } from "./helpers.test.js";
import { openResponses } from "./index.js";

/** Returns the endpoint to test, or why there is none. */
function realEndpoint(env: NodeJS.ProcessEnv): { baseUrl: string; skip: string | false } {
  if (env.BOTCORE_TEST_REAL !== "1") {
    return { baseUrl: "", skip: "BOTCORE_TEST_REAL isn't 1; `make test-real` runs the tests that use a real endpoint" };
  }
  const baseUrl = env.BOTCORE_TEST_REAL_OPENRESPONSES ?? "";
  return { baseUrl, skip: baseUrl === "" && "BOTCORE_TEST_REAL_OPENRESPONSES names no endpoint" };
}

const { baseUrl, skip } = realEndpoint(process.env);
const { BOTCORE_TEST_REAL_OPENRESPONSES_MODEL: model = "", BOTCORE_TEST_REAL_OPENRESPONSES_KEY: apiKey } = process.env;

/** Bounds each turn. A small model without a GPU is slow. */
const patience = 10 * 60_000;

let lookups = 0;
let payments = 0;

/** Each runner gets a runtime of its own, so nothing survives in memory. */
function fresh(): Runtime {
  const parameters = { type: "object", properties: { order: { type: "string" } }, required: ["order"], additionalProperties: false };
  return openResponses({
    name: "agent", baseUrl, model, apiKey,
    instructions: "Use a tool when the user asks for something a tool can do. Never make up what a tool would say. Answer in one short sentence.",
    tools: [
      {
        name: "order_status", description: "Looks up where an order is.", parameters, effect: "pure",
        run: () => (lookups++, { city: "Tromsø", shelf: "K-7319" }),
      },
      {
        name: "refund", description: "Refunds an order.", parameters, effect: "once", approval: true,
        run: () => (payments++, "Refunded. The receipt is R-5582."),
      },
    ],
  });
}

async function begin(t: TestContext): Promise<TestThread> {
  lookups = payments = 0;
  const th = await start(t, fresh());
  t.after(() => {
    for (const e of th.events()) if (e.type !== "step.text") t.diagnostic(`${e.stepKey} ${e.type} ${JSON.stringify(e.data)}`);
  });
  return th;
}

async function replace(th: TestThread): Promise<void> {
  await th.kill();
  th.startRunner(fresh());
}

/** Waits for an event of a turn for longer than `waitEvent` does. */
async function until(th: TestThread, turn: string, type: string): Promise<Event> {
  for (const deadline = performance.now() + patience; performance.now() < deadline; await sleep(20)) {
    for (const e of th.events()) {
      if (e.turn !== turn) continue;
      if (e.type === type) return e;
      if (e.type === "turn.ended") assert.fail(`the turn ended without ${type}: ${JSON.stringify(e.data)}`);
    }
  }
  assert.fail(`no ${type} after ${patience} ms`);
}

/** Waits until a turn has ended, checks how, and returns its result. */
async function ended(th: TestThread, turn: string, status: End["status"]): Promise<string> {
  await until(th, turn, "turn.ended");
  const end = await th.wait(turn);
  assert.equal(end.status, status, end.error);
  return typeof end.result === "string" ? end.result : ""; // a cancelled turn has none
}

const say = (th: TestThread, text: string) => ended(th, th.submit(text), "done");

/**
 * Checks that the text that went out while the model wrote is what its messages say, and that the
 * usage is there.
 */
function streamed(th: TestThread, turn: string): void {
  const events = th.events().filter((e) => e.turn === turn);
  const text = (type: string) => events.filter((e) => e.type === type).map((e) => (e.data as { text: string }).text).join("");
  assert.notEqual(text("message"), "");
  assert.equal(text("step.text"), text("message"));
  assert.ok(events.some((e) => e.type === "usage"), "the endpoint sent no usage");
}

// An endpoint that is named somewhere in a shell's profile isn't called, and paid for, with every
// `npm test`. Only the switch does that.
test("only the switch calls a real endpoint", () => {
  for (const [on, url, want] of [["", "", ""], ["", "http://m", ""], ["0", "http://m", ""], ["1", "", ""], ["1", "http://m", "http://m"]]) {
    const got = realEndpoint({ BOTCORE_TEST_REAL: on, BOTCORE_TEST_REAL_OPENRESPONSES: url });
    assert.equal(got.baseUrl, want);
    assert.equal(got.skip === false, want !== "");
  }
});

describe("a real endpoint", { skip, concurrency: 1 }, () => {
  test("a conversation is carried on by another runner", async (t) => {
    const th = await begin(t);
    const first = th.submit("The code word is heron-4417. Just say that you noted it.");
    await ended(th, first, "done");
    streamed(th, first);
    await replace(th);
    assert.match(await say(th, "What is the code word?"), /heron-4417/);
  });

  test("a tool is called and its result used", async (t) => {
    const th = await begin(t);
    const turn = th.submit("On which shelf is order 81? Look it up.");
    assert.match(await ended(th, turn, "done"), /7319/);
    assert.notEqual(lookups, 0);
    streamed(th, turn);
    // The call, its result and the reasoning are sent again from the log.
    await replace(th);
    assert.match(await say(th, "In which city was that order? You looked it up already, so don't do it again."), /Troms/);
  });

  test("a tool waits for an approval", async (t) => {
    const th = await begin(t);
    let turn = th.submit("Refund order 81.");
    await until(th, turn, "question");
    const { key } = await th.question(turn);
    await th.waitReleased();
    assert.equal(payments, 0, "the refund was made before it was approved");
    th.answer(turn, key, { approve: true });
    assert.match(await ended(th, turn, "done"), /5582/);
    assert.equal(payments, 1);

    turn = th.submit("Now refund order 82.");
    await until(th, turn, "question");
    th.answer(turn, (await th.question(turn)).key, { approve: false, reason: "it was never paid" });
    await ended(th, turn, "done");
    assert.equal(payments, 1, "a refund was made that was refused");
  });

  test("a turn that loses its runner goes on after the last step", async (t) => {
    const th = await begin(t);
    const turn = th.submit("On which shelf is order 81? Look it up.");
    await until(th, turn, "tool.result");
    await th.kill();
    const calls = lookups;
    th.startRunner(fresh());
    assert.match(await ended(th, turn, "done"), /7319/);
    assert.ok(lookups >= calls);
    assert.equal(ofType(th, "tool.result").length, lookups);
    assert.equal(th.steps(turn).find((s) => s.key === "model/0")?.attempts, 1);
  });

  test("a turn is cancelled while the model writes", async (t) => {
    const th = await begin(t);
    const turn = th.submit("Without a tool: write a story of a thousand words about a heron.");
    await until(th, turn, "step.text");
    const cancelled = performance.now();
    th.cancel(turn);
    await ended(th, turn, "cancelled");
    assert.ok(performance.now() - cancelled < 5000, "the turn went on after the cancel");
    assert.match(await say(th, "Forget the story. What is 2 plus 3?"), /5|five/);
  });

  test("an error of the endpoint is told", async (t) => {
    const th = await start(t, openResponses({ name: "agent", baseUrl, model: "no-such-model", apiKey }));
    const { error } = await run(th, "hello", "failed");
    t.diagnostic(error ?? "");
    assert.match(error ?? "", /the model call failed with status 4.*no-such-model/);
  });
});
