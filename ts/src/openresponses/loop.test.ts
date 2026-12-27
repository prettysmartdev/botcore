import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { BotcoreError } from "../core/index.js";
import { rounds } from "../openresponsestest/index.js";
import type { Endpoint } from "../openresponsestest/index.js";
import type { Runtime, Turn } from "../runtime/index.js";
import type { TestThread } from "../runtimetest/index.js";
import { echo, noProblems, ofType, own, run, serve, start } from "./helpers.test.js";
import type { Tool, ToolCall } from "./index.js";
import { noResult } from "./items.js";

/** Waits until the signal ends, and throws its reason. */
function stopped(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason as Error);
    signal.addEventListener("abort", () => reject(signal.reason as Error), { once: true });
  });
}

test("a turn with tools", async (t) => {
  const { endpoint, agent } = await serve(
    t,
    rounds(
      { reasoning: "need two", calls: [{ name: "echo", arguments: `{"a":1}`, id: "c1" }, { name: "object", id: "c2" }] },
      { text: "all done" },
    ),
    { instructions: "be brief", tools: [echo, { name: "object", effect: "idempotent", run: (c) => ({ key: c.idempotencyKey }) }] },
  );
  const th = await start(t, agent);
  const { turn, result } = await run(th, "go", "done");
  noProblems(endpoint);
  assert.equal(result, "all done");
  assert.deepEqual(endpoint.requests[1]!.transcript(), [
    "user: go", "reasoning", "function_call", "function_call", `output: echo {"a":1}`, `output: {"key":"${turn}/tool/0/1/c2"}`,
  ]);
  // step.text is left out: when it is sent depends on time.
  const types = th.events().filter((e) => e.type !== "step.text").map((e) => `${e.stepKey} ${e.type}`);
  assert.deepEqual(types, [
    " turn.started",
    "model/0 openresponses.items", "model/0 reasoning", "model/0 tool.call", "model/0 tool.call", "model/0 usage",
    "tool/0/0/c1 openresponses.items", "tool/0/0/c1 tool.result",
    "tool/0/1/c2 openresponses.items", "tool/0/1/c2 tool.result",
    "model/1 openresponses.items", "model/1 message", "model/1 usage",
    " turn.ended",
  ]);
  assert.deepEqual(th.steps(turn).map((s) => `${s.kind} ${s.key} ${s.effect ?? ""}`), [
    "steer steer/0 ", "step model/0 pure", "step tool/0/0/c1 pure", "step tool/0/1/c2 idempotent", "steer steer/1 ", "step model/1 pure",
  ]);
});

test("a call that can't be run, or whose tool fails, is reported to the model", async (t) => {
  const names = ["n\u0001ö\u200b", "echo", "fails", "strange", "nul", "nothing"];
  const { endpoint, agent } = await serve(
    t,
    rounds({ calls: names.map((name) => ({ name, arguments: name === "echo" ? `{"a` : " " })) }, { text: "ok" }),
    {
      tools: [
        echo,
        { name: "fails", effect: "once", run: () => { throw new Error("card declined"); } },
        { name: "strange", effect: "once", run: () => () => {} },
        { name: "nul", effect: "once", run: () => "a\0b" },
        { name: "nothing", effect: "once", run: async () => {} },
      ],
    },
  );
  await run(await start(t, agent), "go", "done");
  noProblems(endpoint);
  assert.deepEqual(endpoint.requests[1]!.outputs(), [
    String.raw`There is no tool named "n\x01ö\u200b".`,
    "The arguments are not valid JSON, so the tool did not run.",
    "The tool failed: card declined",
    "The tool ran, but its result can't be written as JSON.",
    "a\ufffdb",
    "null",
  ]);
});

// The model hears that the tool failed, and the turn goes on. The test of the SDK for Go has the same cases.
test("an error of a tool that can't be read", async (t) => {
  const fail = (what: string) => ({ get: () => { throw new Error(what); } });
  const broken: [string, unknown][] = [
    ["no error at all", Object.create(null)],
    ["the text", Object.defineProperty(new Error(), "message", fail("no text"))],
    ["the cause", Object.defineProperty(new Error("mute"), "cause", fail("no cause"))],
  ];
  for (const [name, thrown] of broken) {
    for (const effect of ["pure", "once"] as const) {
      await t.test(`${name}, ${effect}`, async (t) => {
        const tool = { name: "fails", effect, run: () => { throw thrown; } };
        const { endpoint, agent } = await serve(t, rounds({ calls: [{ name: "fails" }] }, { text: "ok" }), { tools: [tool] });
        await run(await start(t, agent), "go", "done");
        noProblems(endpoint);
        assert.deepEqual(endpoint.requests[1]!.outputs(), ["The tool failed, and its error can't be read."]);
      });
    }
  }
});

// What broke is in the log of the turn's runner, and not in what the model hears.
test("a tool whose error or result breaks is logged", async (t) => {
  const mute = Object.defineProperty(new Error("mute"), "cause", { get: () => { throw new Error("no cause"); } });
  const { agent } = await serve(t, rounds({ calls: [{ name: "fails" }, { name: "broken" }] }, { text: "ok" }), {
    tools: [
      { name: "fails", effect: "once", run: () => { throw mute; } },
      { name: "broken", effect: "once", run: () => ({ toJSON: () => { throw new Error("no such field"); } }) },
    ],
  });
  const logged: unknown[] = [];
  const warn = (_: string, fields: Record<string, unknown> = {}) => void logged.push([fields.tool, (fields.error as Error).message, !!fields.turn]);
  await run(await start(t, agent, { logger: { debug() {}, info() {}, warn, error() {} } }), "go", "done");
  assert.deepEqual(logged, [["fails", "no cause", true], ["broken", "no such field", true]]);
});

// The right side is what Go's %q gives.
test("approval", async (t) => {
  const refused = "The call was not approved, so the tool did not run.";
  const unreadable = `${refused} Reason: the answer could not be read as an approval.`;
  for (const [answer, runs, output] of [
    [{ approve: true }, 1, "paid"],
    [true, 1, "paid"],
    [{ approve: false, reason: "too much" }, 0, `${refused} Reason: too much`],
    [false, 0, refused],
    [null, 0, refused],
    ["yes", 0, unreadable],
    [{ approve: "yes" }, 0, unreadable],
    [{ approve: true, reason: 1 }, 0, unreadable],
  ] as const) {
    await t.test(JSON.stringify(answer), async (t) => {
      let ran = 0;
      const { endpoint, agent } = await serve(t, rounds({ calls: [{ name: "pay", arguments: `{"amount":42}`, id: "c" }] }, { text: "ok" }), {
        tools: [{ name: "pay", effect: "once", approval: true, run: () => (ran++, "paid") }],
      });
      const th = await start(t, agent);
      const turn = th.submit("go");
      const { key, question } = await th.question(turn);
      assert.equal(key, "approve/0/0/c");
      assert.deepEqual(question, {
        text: `Run the tool "pay" with {"amount":42}?`,
        data: { arguments: { amount: 42 }, call_id: "c", tool: "pay" },
      });
      await th.waitReleased(); // the turn holds no runner while it waits
      th.answer(turn, key, answer);
      const end = await th.wait(turn);
      assert.equal(end.status, "done", end.error);
      noProblems(endpoint);
      assert.equal(ran, runs);
      assert.equal(endpoint.requests.length, 2, "the first model call must not be repeated");
      assert.deepEqual(endpoint.requests[1]!.outputs(), [output]);
    });
  }
});

test("the limit on model calls", async (t) => {
  const { endpoint, agent } = await serve(t, () => ({ calls: [{ name: "echo" }] }), { maxModelCalls: 3, tools: [echo] });
  const { error } = await run(await start(t, agent), "go", "failed");
  assert.equal(
    error,
    "openresponses: the turn made 3 model calls and is not finished (raise the runtime's limit on model calls if the task needs more)",
  );
  assert.equal(endpoint.requests.length, 3);
  noProblems(endpoint);
});

// A once tool whose outcome is lost: interrupted, or because it said so.
for (const how of ["interrupted", "reported"]) {
  for (const resolve of [false, true]) {
    test(`an unknown outcome, ${how}, ${resolve ? "with" : "without"} a way to look it up`, async (t) => {
      const keys: string[] = [];
      let begun!: () => void;
      const started = new Promise<void>((done) => (begun = done));
      const pay: Tool = {
        name: "pay",
        effect: "once",
        async run({ idempotencyKey, signal }) {
          keys.push(idempotencyKey);
          if (how === "reported") throw new Error("timeout", { cause: new BotcoreError("outcome_unknown") });
          begun();
          return stopped(signal);
        },
      };
      if (resolve) pay.unknown = ({ idempotencyKey }) => (keys.push(idempotencyKey), "it was paid");
      const { endpoint, agent } = await serve(
        t,
        (r) => (r.user() === "go" && r.round() === 0 ? { calls: [{ name: "pay", id: "c" }] } : { text: "ok" }),
        { tools: [pay] },
      );
      const th = await start(t, agent);
      const turn = th.submit("go");
      if (how === "interrupted") {
        await started;
        await th.kill();
        th.startRunner(agent);
      }
      const end = await th.wait(turn);
      if (resolve) {
        assert.equal(end.status, "done", end.error);
        assert.equal(keys.length, 2);
        assert.equal(keys[0], keys[1], "want the same key for the tool and the look-up");
        assert.deepEqual(endpoint.requests[1]!.outputs(), ["it was paid"]);
      } else {
        assert.equal(end.status, "failed");
        const why = how === "reported"
          ? "the outcome is unknown: timeout"
          : `step "tool/0/0/c" began earlier and never reported back, so its outcome is unknown`;
        assert.equal(end.error, `openresponses: tool "pay", call c: ${why}`);
        // The thread still works, and the model isn't told more than is known.
        await run(th, "and now?", "done");
        assert.equal(endpoint.requests[1]!.transcript()[2], `output: ${noResult}`);
        assert.equal(keys.length, 1);
      }
      noProblems(endpoint);
    });
  }
}

test("a tool that is cut short by the end of the turn has no result to store", async (t) => {
  let begun!: () => void;
  const started = new Promise<void>((done) => (begun = done));
  const { agent } = await serve(t, rounds({ calls: [{ name: "slow" }] }), {
    tools: [{ name: "slow", effect: "once", run: ({ signal }) => (begun(), stopped(signal)) }],
  });
  const th = await start(t, agent);
  const turn = th.submit("go");
  await started;
  th.cancel(turn);
  assert.equal((await th.wait(turn)).status, "cancelled");
  assert.deepEqual(ofType(th, "tool.result"), []);
});

// The tool may only have broken because the machine was suspended.
test("a tool that breaks after the runner stood still has no result either", async (t) => {
  for (const [effect, runs, output] of [["once", 1, "looked up"], ["idempotent", 2, "paid"]] as const) {
    await t.test(effect, async (t) => {
      let [ran, day] = [0, 0];
      const now = Date.now.bind(Date);
      t.mock.method(Date, "now", () => now() + day);
      const { endpoint, agent } = await serve(t, rounds({ calls: [{ name: "pay" }] }, { text: "ok" }), {
        tools: [{
          name: "pay",
          effect,
          run: () => {
            if (++ran > 1) return "paid";
            day += 3_600_000;
            throw new Error("connection reset");
          },
          unknown: () => "looked up",
        }],
      });
      await run(await start(t, agent), "go", "done");
      assert.deepEqual([ran, endpoint.requests.at(-1)?.outputs()], [runs, [output]]);
      noProblems(endpoint);
    });
  }
});

/** The runtime with a call of at around each call on its turns, which is where a test makes the runner die. */
function boundary(agent: Runtime, at: (signal: AbortSignal, point: string) => Promise<void>): Runtime {
  const around = async <T>(turn: Turn, key: string, call: () => Promise<T>): Promise<T> => {
    await at(turn.signal, `before ${key}`);
    const value = await call();
    await at(turn.signal, `after ${key}`);
    return value;
  };
  return {
    ...agent,
    async open(thread, signal) {
      const session = await agent.open(thread, signal);
      return {
        runTurn: (turn) =>
          session.runTurn({
            id: turn.id,
            input: turn.input,
            signal: turn.signal,
            history: (after, options) => turn.history(after, options),
            spawn: (key, child, options) => turn.spawn(key, child, options),
            join: (threads, options) => turn.join(threads, options),
            setResult: (value) => turn.setResult(value),
            send: (queue, kind, data) => turn.send(queue, kind, data),
            ask: (key, question, options) => around(turn, key, () => turn.ask(key, question, options)),
            steer: (key, options) => around(turn, key, () => turn.steer(key, options)),
            step: (key, effect, fn, options) =>
              around(turn, key, () =>
                turn.step(key, effect, async (step) => {
                  await at(step.signal, `began ${key}`);
                  const value = await fn(step);
                  await at(step.signal, `ran ${key}`);
                  return value;
                }, options),
              ),
          }),
      };
    },
  };
}

/**
 * Plays two turns to their end, the first with an approval, a once tool, an idempotent one, and
 * input that is steered in while that runs. The runner dies at the point with the given number, and
 * another takes over. With -1 none does.
 */
async function play(t: TestContext, killAt: number) {
  const points: string[] = [];
  const charges = new Map<string, number>();
  let steered = false;
  let th!: TestThread;
  const pay = {
    name: "pay",
    effect: "once" as const,
    approval: true,
    run: ({ idempotencyKey: key }: ToolCall) => (charges.set(key, (charges.get(key) ?? 0) + 1), "charged"),
    unknown: ({ idempotencyKey: key }: ToolCall) => (charges.has(key) ? "charged" : "not charged"),
  };
  const read: Tool = {
    name: "read",
    effect: "idempotent",
    run() {
      if (!steered && !th.steer("hurry").steered) throw new Error("the running turn did not take the input");
      steered = true;
      return "page";
    },
  };
  const { endpoint, agent } = await serve(
    t,
    (r) => {
      if (r.user() === "order" && r.round() === 0) {
        return { reasoning: "think", text: "Let me see.", calls: [{ name: "pay", arguments: `{"b":2,"a":1}`, id: "pay-1" }, { name: "read" }] };
      }
      if (r.user() === "thanks" && r.round() === 0) return { calls: [{ name: "read" }] };
      return { reasoning: "sum up", text: r.transcript().join("|") };
    },
    { tools: [pay, read] },
  );
  let died = false;
  const mortal = boundary(agent, async (signal, point) => {
    points.push(point);
    if (points.length !== killAt + 1) return;
    died = true;
    await stopped(signal);
  });
  th = await start(t, mortal);
  for (const text of ["order", "thanks"]) {
    const turn = th.submit(text);
    const has = (type: string) => th.events().find((e) => e.turn === turn && e.type === type);
    for (let answered = false; !has("turn.ended"); await sleep(1)) {
      if (died) {
        died = false;
        await th.kill();
        th.startRunner(mortal);
      }
      const question = has("question");
      if (question && !answered) {
        answered = true;
        th.answer(turn, question.stepKey, { approve: true });
      }
    }
    const end = await th.wait(turn);
    assert.equal(end.status, "done", end.error);
  }
  noProblems(endpoint);
  return { points, charges, th };
}

// Killed at every point around every step: the same stored output as a clean run, and no once tool
// repeated. e2e/ has the same with real processes and a real botcore.
test("killed at every step boundary", { concurrency: 4, timeout: 120_000 }, async (t) => {
  const clean = await play(t, -1);
  const want = own(clean.th);
  assert.ok(clean.points.length >= 40, `only ${clean.points.length} points: ${clean.points}`);
  await Promise.all(
    clean.points.map((point, i) =>
      t.test(`${i} ${point}`, async (t) => {
        const { points, charges, th } = await play(t, i);
        assert.equal(points[i], point);
        if (point === "began tool/0/0/pay-1") {
          // Nobody can know whether it ran, and here it did not. The model is told what the look-up
          // found, so the output has to differ.
          assert.equal(charges.size, 0);
          assert.match(ofType(th, "tool.result").join(), /not charged/);
          return;
        }
        assert.deepEqual([...charges.values()], [1]);
        assert.deepEqual(own(th), want);
      }),
    ),
  );
});

test("a session that stays open and a new one per turn send the same requests", async (t) => {
  const bodies = async (idleTimeout: number) => {
    const { endpoint, agent } = await serve(
      t,
      (r) => {
        if (r.user() === "fail") return { status: 500, text: "out of order" };
        if (r.round() === 0) return { reasoning: "hm", calls: [{ name: "echo", arguments: `{"z":1,"a":"<&>"}` }] };
        return { text: r.transcript().join("|") };
      },
      { tools: [echo] },
    );
    const th = await start(t, agent, { idleTimeout });
    await run(th, "one", "done");
    await run(th, "fail", "failed");
    await run(th, "two", "done");
    noProblems(endpoint);
    return endpoint.requests.map((r: Endpoint["requests"][number]) => r.json);
  };
  const [warm, cold] = [await bodies(3_600_000), await bodies(-1)];
  assert.equal(warm.length, 5);
  assert.deepEqual(warm, cold);
});
