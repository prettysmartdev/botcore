// What the runner does with the failure of a turn that may only show that the runner stood still for
// longer than its lease, or was cut off. The clock is the test's own.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { BotcoreError, hasCode, Log, moment, sleep } from "../core/index.js";
import { Conn } from "../wire/index.js";
import type { End, Offer } from "../wire/index.js";
import { unreachable } from "../wiretest/index.js";
import type { Method } from "../wiretest/index.js";
import { Box, clock, Gate, longTTL, on, silent, start, warm } from "./harness.test.js";
import { Hold } from "./hold.js";
import type { Effect, Turn } from "./index.js";

const never = new Promise<never>(() => {});
const own = () => Promise.reject(new Error("the model didn't answer"));

const step = (turn: Turn, effect: Effect = "pure", text = "") =>
  turn.step("work", effect, (s) => {
    if (text) s.text(text);
    return 1;
  });

type Run = (turn: Turn, reached: () => void) => Promise<unknown>;

/**
 * Runs a turn and stops the process for ms when run calls reached, or when the call named by hang
 * has arrived, which gets no answer. It returns what botcore was sent.
 */
async function stopped(t: TestContext, ms: number, run: Run, hang?: "begin" | "commit") {
  const { pass, suspend } = clock(t);
  const reached = new Gate();
  const box = new Box({ run: async (turn) => void (await run(turn, () => reached.open())) });
  const silent = () => (reached.open(), never);
  const { s, stop } = await start(box, hang ? { [hang]: silent } : {}, warm);
  s.assign(on("th", 4, "turn", 30_000));
  await pass("the turn to be in the middle", () => reached.opened);
  await suspend(ms);
  await pass("the turn to be over", () => box.calls.includes("close th") || s.ends.length > 0);
  const got = { ends: [...s.ends], saves: [...s.saves], commits: [...s.commits] };
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
  return got;
}

test("a runner that stood still for longer than its lease", async (t) => {
  // Every timer of a call that was on its way runs before that of the self-stop, which is due too.
  const late = async (reached: () => void) => {
    reached();
    await sleep(5_000, new AbortController().signal);
  };
  const lost: [string, Run, ("begin" | "commit")?][] = [
    ["while a step begins", (turn) => step(turn), "begin"],
    ["while a step is stored", (turn) => step(turn), "commit"],
    ["and its runtime makes an error of its own of that", (turn) => step(turn).catch(own), "commit"],
    ["and a call of the runtime's own fails", (_, reached) => late(reached).then(own)],
    ["and a step fails", (turn, reached) => turn.step("work", "idempotent", () => late(reached).then(own))],
    ["and a once step fails", (turn, reached) => turn.step("work", "once", () => late(reached).then(own))],
    ["and the result can't be encoded", (turn, reached) => late(reached).then(() => turn.setResult(NaN))],
  ];
  for (const [name, run, hang] of lost) {
    await t.test(name, async (t) => {
      const { ends, saves, commits } = await stopped(t, 40_000, run, hang);
      assert.deepEqual({ ends, saves }, { ends: [], saves: [] });
      if (!hang) assert.deepEqual(commits, [], "the step was stored as failed");
    });
  }
  await t.test("and the turn is done", async (t) => {
    const { ends } = await stopped(t, 40_000, (_, reached) => late(reached));
    assert.deepEqual(ends, [{ turn: "turn", status: "done" }]);
  });
  await t.test("for less than that, and the turn fails", async (t) => {
    const { ends } = await stopped(t, 10_000, (_, reached) => late(reached).then(own));
    assert.deepEqual(ends, [{ turn: "turn", status: "failed", error: "the model didn't answer" }]);
  });
});

test("a heartbeat that works after the process stood still", async (t) => {
  const hold = (t: TestContext) => {
    let [up, day] = [1_000_000, Date.now()];
    t.mock.method(performance, "now", () => up);
    t.mock.method(Date, "now", () => day);
    const running = new AbortController().signal;
    const offer: Offer = { lease: { thread: "th", epoch: 4n, runnerId: "r1" }, ttl: longTTL, turn: "turn", runtime: "agent" };
    const runtime = { name: "agent", version: "", replay: true, steer: true, park: true };
    const h = new Hold(running, running, new Conn({ url: "http://127.0.0.1:1", token: "secret" }), offer, runtime, new Log(silent));
    t.after(() => h.release());
    h.accepted(moment(), longTTL);
    return { h, sleep: (ms: number, seen = true) => ((day += ms), void (up += seen ? ms : 1)) };
  };
  await t.test("doesn't overtake the self-stop", (t) => {
    const { h, sleep } = hold(t);
    sleep(longTTL);
    h.renewed(moment());
    assert.ok(hasCode(h.owned.signal.reason, "lease_lost"));
  });
  await t.test("is not stopped by the time of day, and counts for this turn only", (t) => {
    const { h, sleep } = hold(t);
    sleep(longTTL, false);
    h.renewed(moment());
    assert.deepEqual([h.owned.ended, h.lapsed], [false, true]);
    h.accepted(moment(), longTTL);
    assert.equal(h.lapsed, false);
  });
});

// The clock that timers go by can stand still while the machine is suspended.
test("a machine that was suspended for longer than a lease", async (t) => {
  for (const [name, wait] of [["at once", 0], ["after a heartbeat", longTTL]] as const) {
    await t.test(`the turn fails ${name}`, async (t) => {
      const { pass } = clock(t);
      let day = Date.now();
      t.mock.method(Date, "now", () => day);
      const box = new Box({
        run: async (turn) => {
          if (turn.id === "t2") return own();
          day += 2 * longTTL;
          await sleep(wait, turn.signal);
          return own();
        },
      });
      const { s, stop } = await start(box, {}, warm);
      s.assign(on("th", 4, "t1"));
      await pass("the instance to close", () => box.calls.includes("close th"));
      assert.deepEqual([s.ends, s.saves], [[], []]);
      if (wait) assert.ok(s.calls("heartbeat") > 0);
      // That was then.
      s.assign(on("th", 5, "t2"));
      await pass("the next turn to end", () => s.ends.length > 0);
      assert.deepEqual(s.ends, [{ turn: "t2", status: "failed", error: "the model didn't answer" }]);
      let over = false;
      void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
    });
  }
});

// The lease stands all the while, and the runner lets it run out: nobody else may have the thread
// while something could go on here.
test("a call that gives up without an answer of botcore's is no failure of the turn", async (t) => {
  const calls: [string, Method, (turn: Turn) => Promise<unknown>][] = [
    ["beginning a step", "beginStep", (turn) => step(turn)],
    ["storing a step", "commitStep", (turn) => step(turn)],
    ["storing a once step", "commitStep", (turn) => step(turn, "once")],
    ["storing text", "streamText", (turn) => step(turn, "idempotent", "hello")],
    ["asking", "beginStep", (turn) => turn.ask("q", { text: "Go on?" })],
    ["reading the history", "listEvents", async (turn) => {
      for await (const _ of turn.history()) break;
    }],
  ];
  // With what the runtime makes of the error.
  const outages: [string, Error, (err: Error) => Error][] = [
    ["can't be reached", unreachable, (err) => err],
    ["is unavailable, and the runtime throws its own error", new BotcoreError("unavailable"), () => new Error("the agent gave up")],
  ];
  for (const [name, method, call] of calls) {
    for (const [how, outage, make] of outages) {
      await t.test(`${name} while botcore ${how}`, async (t) => {
        const { pass, wait } = clock(t);
        let stoppedBy: unknown;
        const box = new Box({
          run: async (turn) => {
            try {
              await call(turn);
            } catch (err) {
              stoppedBy = turn.signal.reason;
              throw make(err as Error);
            }
          },
        });
        const { s, stop } = await start(box, {}, warm);
        s.failNext(method, ...Array<Error>(1_000).fill(outage));
        s.assign(on("th", 4, "turn"));
        await pass("the instance to close", () => box.calls.includes("close th"));
        assert.equal(stoppedBy, undefined, "the turn was stopped");
        assert.deepEqual([s.ends, s.saves], [[], []]);
        const beats = s.calls("heartbeat");
        assert.ok(beats > 0);
        await wait(longTTL / 2);
        assert.equal(s.calls("heartbeat"), beats, "the lease was renewed after the turn was dropped");
        let over = false;
        void stop().finally(() => (over = true));
        await pass("the runner to stop", () => over);
      });
    }
  }
});

test("failures of calls that say nothing against the turn's own", async (t) => {
  const failed = (error: string): End[] => [{ turn: "turn", status: "failed", error }];
  const cases: [string, Error[], (turn: Turn) => Promise<unknown>, End[]][] = [
    ["botcore refuses", [new BotcoreError("invalid", "the key is too long")], (turn) => step(turn), failed("the key is too long")],
    ["botcore fails", [new BotcoreError("internal", "a bug")], (turn) => step(turn), failed("a bug")],
    ["a tenant limit", [new BotcoreError("busy", "too much")], (turn) => step(turn), failed("too much")],
    ["an outage that is over in time", Array<Error>(10).fill(unreachable), (turn) => step(turn).then(own), failed("the model didn't answer")],
    ["the runtime did without", Array<Error>(1_000).fill(unreachable), (turn) => step(turn).catch(() => {}), [{ turn: "turn", status: "done" }]],
  ];
  for (const [name, errors, run, want] of cases) {
    await t.test(name, async (t) => {
      const { pass } = clock(t);
      const box = new Box({ run: async (turn) => void (await run(turn)) });
      const { s, stop } = await start(box);
      s.failNext("beginStep", ...errors);
      s.assign(on("th", 4, "turn"));
      await pass("the instance to close", () => box.calls.includes("close th"));
      assert.deepEqual(s.ends, want);
      let over = false;
      void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
    });
  }
});
