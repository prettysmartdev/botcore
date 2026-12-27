// What the runner does with the failure of a turn that may only show that the runner stood still for
// longer than its lease, or was cut off. The clock is the test's own.

import assert from "node:assert/strict";
import { test } from "node:test";
import type { TestContext } from "node:test";

import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import { BotcoreError, hasCode, Log, moment, sleep } from "../core/index.js";
import { Conn } from "../wire/index.js";
import type { End, Offer, Outcome, Save } from "../wire/index.js";
import { unreachable } from "../wiretest/index.js";
import type { Method } from "../wiretest/index.js";
import { Box, clock, Gate, longTTL, on, silent, start, untilStopped, warm } from "./harness.test.js";
import { Hold } from "./hold.js";
import { StepError } from "./index.js";
import type { Effect, Runtime, Turn } from "./index.js";
import { TurnRun } from "./turn.js";

const never = new Promise<never>(() => {});
const own = () => Promise.reject(new Error("the model didn't answer"));

/** What botcore hears of a turn that has to run again: the thread is free, and the attempt counts. */
const dropped: Save = { refs: {}, release: true, unstarted: "" };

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
async function stopped(t: TestContext, ms: number, run: Run, hang?: "begin" | "commit" | "text") {
  const { pass, suspend } = clock(t);
  const reached = new Gate();
  const box = new Box({ run: async (turn) => void (await run(turn, () => reached.open())) });
  const silent = () => (reached.open(), never);
  const { s, stop } = await start(box, hang ? { [hang]: silent } : {}, warm);
  s.assign(on("th", 4, "turn", 30_000));
  await pass("the turn to be in the middle", () => reached.opened);
  await suspend(ms);
  await pass("the turn to be over", () => box.calls.includes("close th") || s.ends.length > 0);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
  return { ends: s.ends, saves: s.saves, commits: s.commits };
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
      assert.deepEqual({ ends, saves }, { ends: [], saves: [dropped] });
      if (!hang) assert.deepEqual(commits, [], "the step was stored as failed");
    });
  }
  // Only botcore's answer ends such a call, or the self-stop.
  for (const [what, hang] of [["is stored", "commit"], ["has its last text stored", "text"]] as const) {
    await t.test(`while a once step ${what}`, async (t) => {
      let got: unknown;
      const run = (turn: Turn) => step(turn, "once", "paid").catch((err: unknown) => ((got = err), own()));
      const { ends, commits } = await stopped(t, 40_000, run, hang);
      assert.deepEqual({ ends, commits }, { ends: [], commits: [] });
      assert.ok(got !== undefined && !(got instanceof StepError), String(got));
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

/** A hold without a runner. sleep lets time go by, of which the timers see nothing if seen is false. */
function suspendable(t: TestContext) {
  let [up, day] = [1_000_000, Date.now()];
  t.mock.method(performance, "now", () => up);
  t.mock.method(Date, "now", () => day);
  const running = new AbortController().signal;
  const offer: Offer = { lease: { thread: "th", epoch: 4n, runnerId: "r1" }, ttl: longTTL, turn: "turn", runtime: "agent" };
  const runtime = { name: "agent", version: "", replay: true, steer: true, park: true };
  const spans = new InMemorySpanExporter();
  const tracerProvider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter: spans })] });
  const conn = new Conn({ url: "http://127.0.0.1:1", token: "secret", tracerProvider });
  const h = new Hold(running, running, running, conn, offer, runtime, new Log(silent));
  t.after(() => h.release());
  h.accepted(moment(), longTTL);
  return { h, conn, spans, sleep: (ms: number, seen = true) => ((day += ms), void (up += seen ? ms : 1)) };
}

test("a cancelled turn ends as such, also past the lease", async (t) => {
  const { h, conn, sleep } = suspendable(t);
  const turn = new TurnRun(h, conn.telemetry, on("th", 4, "turn"));
  sleep(longTTL);
  h.unrely();
  h.cancelTurn("turn");
  assert.deepEqual(turn.conclude(new Error("the model didn't answer")), { turn: "turn", status: "cancelled" });
});

test("for the telemetry, a turn that runs again was lost and didn't fail", (t) => {
  const { h, conn, spans, sleep } = suspendable(t);
  const turn = new TurnRun(h, conn.telemetry, on("th", 4, "turn"));
  sleep(longTTL);
  h.unrely();
  assert.equal(turn.conclude(new Error("the model didn't answer")), undefined);
  assert.ok(turn.dropped);
  turn.finish();
  assert.deepEqual(spans.getFinishedSpans().map((s) => s.attributes["botcore.status"]), ["lost"]);
});

test("a heartbeat that works after the process stood still", async (t) => {
  await t.test("doesn't overtake the self-stop", (t) => {
    const { h, sleep } = suspendable(t);
    sleep(longTTL);
    h.renewed(moment());
    assert.ok(hasCode(h.owned.signal.reason, "lease_lost"));
  });
  await t.test("doesn't hide the lapse from a turn that has just returned", (t) => {
    const { h, sleep } = suspendable(t);
    sleep(longTTL);
    h.unrely();
    h.renewed(moment());
    assert.deepEqual([h.owned.ended, h.lapsed], [false, true]);
  });
  await t.test("is not stopped by the time of day, and counts for this turn only", (t) => {
    const { h, sleep } = suspendable(t);
    sleep(longTTL, false);
    h.renewed(moment());
    assert.deepEqual([h.owned.ended, h.lapsed], [false, true]);
    h.accepted(moment(), longTTL);
    assert.equal(h.lapsed, false);
  });
});

// The clock that timers go by can stand still while the machine is suspended.
test("a machine that was suspended for longer than a lease", async (t) => {
  // Not after a minute: the runner takes the stand-in's stream for dead then, as it is silent, and the
  // next offer could get lost with it.
  for (const [name, wait] of [["at once", 0], ["after a heartbeat", longTTL / 2]] as const) {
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
      await pass("the thread to be given back", () => s.saves.length > 0);
      assert.deepEqual([s.ends, s.saves], [[], [dropped]]);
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

// The runner gives the thread back without a pause, once the instance is closed, and the attempt counts.
test("a call that gives up without an answer of botcore's is no failure of the turn", async (t) => {
  const calls: [string, Method, (turn: Turn) => Promise<unknown>][] = [
    ["beginning a step", "beginStep", (turn) => step(turn)],
    ["storing a step", "commitStep", (turn) => step(turn)],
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
        await pass("the thread to be given back", () => s.saves.length > 0);
        assert.equal(stoppedBy, undefined, "the turn was stopped");
        assert.deepEqual([s.ends, s.saves], [[], [dropped]]);
        assert.deepEqual(box.calls.slice(-2), ["run turn", "close th"]);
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

/** Ends after so long with the reason that AbortSignal.timeout gives, unless there is another. */
function limit(ms: number, reason: unknown = new DOMException("too late", "TimeoutError")): AbortController {
  const c = new AbortController();
  setTimeout(() => c.abort(reason), ms);
  return c;
}

test("failures of calls that say nothing against the turn's own", async (t) => {
  const failed = (error: string): End[] => [{ turn: "turn", status: "failed", error }];
  const cases: [string, Error[], (turn: Turn) => Promise<unknown>, End[]][] = [
    ["botcore refuses", [new BotcoreError("invalid", "the key is too long")], (turn) => step(turn), failed("the key is too long")],
    ["botcore fails", [new BotcoreError("internal", "a bug")], (turn) => step(turn), failed("a bug")],
    ["a tenant limit", [new BotcoreError("busy", "too much")], (turn) => step(turn), failed("too much")],
    ["an outage that is over in time", Array<Error>(10).fill(unreachable), (turn) => step(turn).then(own), failed("the model didn't answer")],
    ["the runtime cancels the call", Array<Error>(1_000).fill(unreachable), async (turn) => {
      const cancel = new AbortController();
      setTimeout(() => cancel.abort(), 5_000);
      await turn.step("work", "pure", () => 1, { signal: cancel.signal }).catch(own);
    }, failed("the model didn't answer")],
    ["its time is up, but not in a call", [], async (turn) => {
      await turn.step("work", "pure", (s) => sleep(60_000, s.signal), { signal: limit(5_000).signal });
    }, failed("too late")],
    ["its time is up before the next call", [], async (turn) => {
      const { signal } = limit(5_000);
      await turn.step("long", "pure", () => new Promise((over) => signal.addEventListener("abort", () => over(1))), { signal });
      const late = [
        turn.ask("q", { text: "Go on?" }, { signal }),
        turn.history(0, { signal })[Symbol.asyncIterator]().next(),
        turn.step("work", "pure", () => 1, { signal }),
      ];
      const got = await Promise.allSettled(late);
      assert.deepEqual(got.map((r) => r.status), ["rejected", "rejected", "rejected"]);
      await Promise.all(late);
    }, failed("too late")],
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

/** A turn on a machine that can be suspended, so that only the time of day goes on. */
async function onSuspended(t: TestContext, box: Box, ends: number) {
  const { pass } = clock(t);
  let day = Date.now();
  t.mock.method(Date, "now", () => day);
  const { s, stop } = await start(box);
  return {
    suspend: () => void (day += 2 * longTTL),
    run: async () => {
      s.assign(on("th", 4, "turn"));
      await pass("the thread to be given up", () => s.saves.length > 0);
      assert.equal(s.ends.length, ends);
      let over = false;
      void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
      return s;
    },
  };
}

test("a once step that breaks on a machine that was suspended", async (t) => {
  const broken = (turn: Turn, thrown: unknown = new Error("the model didn't answer")) =>
    turn.step("pay", "once", () => {
      m.suspend();
      throw thrown;
    });
  let m: Awaited<ReturnType<typeof onSuspended>>;
  await t.test("its turn is dropped", async (t) => {
    m = await onSuspended(t, new Box({ run: (turn) => broken(turn) }), 0);
    const s = await m.run();
    assert.deepEqual([s.saves, s.commits], [[dropped], []]);
  });
  // The runtime goes on as a rerun would.
  for (const thrown of [new Error("own"), new DOMException("own", "AbortError")]) {
    await t.test(`its outcome is unknown to a runtime that handles that, ${thrown.name}`, async (t) => {
      const got: unknown[] = [];
      const run = async (turn: Turn) => {
        for (let i = 0; i < 2; i++) await broken(turn, thrown).catch((err: unknown) => got.push(err));
      };
      m = await onSuspended(t, new Box({ run }), 1);
      const s = await m.run();
      assert.ok(got.length === 2 && got.every((err) => hasCode(err, "outcome_unknown")), String(got));
      assert.match(String(got[0]), /step "pay" broke after its runner had stood still, so its outcome is unknown: .*own/);
      assert.deepEqual([s.ends, s.commits], [[{ turn: "turn", status: "done" }], []]);
    });
  }
});

// If botcore takes the text, the thread is still this runner's, and the step is stored. Otherwise no
// failure is, as for any other that comes to light then.
test("a machine that was suspended during the last text of a once step", async (t) => {
  for (const refused of [false, true]) {
    await t.test(refused ? "refused" : "stored", async (t) => {
      const { pass } = clock(t);
      let day = Date.now();
      t.mock.method(Date, "now", () => day);
      let got: unknown;
      const box = new Box({ run: async (turn) => void (await step(turn, "once", "paid").catch((err: unknown) => ((got = err), own()))) });
      const text = () => {
        day += 2 * longTTL;
        if (refused) throw new BotcoreError("invalid");
      };
      const { s, stop } = await start(box, { text });
      s.assign(on("th", 4, "turn"));
      await pass("the thread to be given up", () => s.saves.length > 0);
      assert.deepEqual(s.commits.map((c) => c.result), refused ? [] : [{ value: "1" }]);
      assert.deepEqual(s.ends, refused ? [] : [{ turn: "turn", status: "done" }]);
      assert.equal(hasCode(got, "outcome_unknown"), refused);
      if (refused) assert.match((got as Error).message, /^the work of step "work" was done, but its runner had stood still/);
      let over = false;
      void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
    });
  }
});

test("what else can end on a machine that was suspended", async (t) => {
  let m: Awaited<ReturnType<typeof onSuspended>>;
  await t.test("a step can tell", async (t) => {
    const got: boolean[] = [];
    const run = (turn: Turn) =>
      turn.step("work", "pure", (step) => {
        got.push(step.interrupted);
        m.suspend();
        got.push(step.interrupted);
      });
    m = await onSuspended(t, new Box({ run }), 1);
    await m.run();
    assert.deepEqual(got, [false, true]);
  });
  await t.test("an open that fails", async (t) => {
    const box = new Box({ open: () => (m.suspend(), own()) });
    m = await onSuspended(t, box, 0);
    assert.deepEqual((await m.run()).saves, [dropped]);
    assert.deepEqual(box.calls, ["open th"]);
  });
  // It would only fail later otherwise, with less of a reason.
  for (const effect of ["pure", "once"] as const) {
    await t.test(`a ${effect} step under a runtime that can't replay`, async (t) => {
      const run = (turn: Turn) => turn.step("work", effect, () => (m.suspend(), own()));
      m = await onSuspended(t, new Box({ run }, { replay: false, steer: true }), 1);
      const s = await m.run();
      assert.equal(s.ends[0]?.status, "failed");
      assert.match(s.ends[0]?.error ?? "", /the model didn't answer/);
      assert.equal(s.commits.length, effect === "once" ? 1 : 0);
    });
  }
});

test("a call that got no answer, under a runtime that can't replay", async (t) => {
  const { pass } = clock(t);
  const { s, stop } = await start(new Box({ run: async (turn) => void (await step(turn).catch(own)) }, { replay: false, steer: true }));
  s.failNext("beginStep", ...Array<Error>(1_000).fill(unreachable));
  s.assign(on("th", 4, "turn"));
  await pass("the thread to be given up", () => s.saves.length > 0);
  assert.deepEqual(s.ends, [{ turn: "turn", status: "failed", error: "the model didn't answer" }]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});

test("an open that ends past the lease", async (t) => {
  const { pass, suspend } = clock(t);
  const opening = new Gate();
  const box = new Box({
    open: async () => {
      opening.open();
      await sleep(5_000, new AbortController().signal);
      return own();
    },
  });
  const { s, stop } = await start(box);
  s.assign(on("th", 4, "turn", 30_000));
  await pass("the instance to be opened", () => opening.opened);
  await suspend(40_000);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
  assert.deepEqual(s.ends, []);
});

// A time limit of the runtime's own can end a call that botcore doesn't answer.
test("a time limit in an outage", async (t) => {
  const late = new DOMException("too late", "TimeoutError");
  const own = new Error("too slow", { cause: late });
  const begin = (turn: Turn, signal: AbortSignal) => turn.step("work", "pure", () => 1, { signal });
  const cases: [string, Method, (turn: Turn, signal: AbortSignal) => Promise<unknown>, Error?][] = [
    ["beginning a step", "beginStep", begin],
    ["with a reason of its own", "beginStep", begin, own],
    ["passed on by a cancel", "beginStep", (turn, signal) => begin(turn, AbortSignal.any([signal])), own],
    ["reading the history", "listEvents", async (turn, signal) => {
      for await (const _ of turn.history(0, { signal })) break;
    }],
  ];
  for (const [name, method, call, reason = late] of cases) {
    await t.test(name, async (t) => {
      const { pass } = clock(t);
      let thrown: unknown;
      const run = async (turn: Turn) => {
        await call(turn, limit(5_000, reason).signal).catch((err: unknown) => (thrown = err));
        throw new Error("the agent gave up");
      };
      const { s, stop } = await start(new Box({ run }), {}, warm);
      s.failNext(method, ...Array<Error>(1_000).fill(unreachable));
      s.assign(on("th", 4, "turn"));
      await pass("the thread to be given back", () => s.saves.length > 0);
      assert.equal(thrown, reason);
      assert.deepEqual([s.ends, s.saves], [[], [dropped]]);
      let over = false;
      void stop().finally(() => (over = true));
      await pass("the runner to stop", () => over);
    });
  }
});

// Text that botcore gets with a later try leaves no doubt.
test("text that arrives late", async (t) => {
  const { pass } = clock(t);
  const run = async (turn: Turn) => {
    await turn.step("work", "pure", async (s) => {
      s.text("hello");
      await sleep(45_000, turn.signal);
    });
    await own();
  };
  const { s, stop } = await start(new Box({ run }));
  // More than fit into the time of one call.
  s.failNext("streamText", ...Array<Error>(30).fill(unreachable));
  s.assign(on("th", 4, "turn", 15_000));
  await pass("the thread to be given up", () => s.saves.length > 0);
  assert.deepEqual(s.ends, [{ turn: "turn", status: "failed", error: "the model didn't answer" }]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});

// botcore has said that there is no answer yet, so the time limit of the wait is the runtime's own,
// whatever becomes of the call that it ends.
test("a time limit of a wait", async (t) => {
  const { pass } = clock(t);
  const run = async (turn: Turn) => void (await turn.ask("q", { text: "Go on?" }, { signal: limit(5_000).signal }));
  const begin = (): Outcome => {
    s.failNext("beginStep", ...Array<Error>(1_000).fill(unreachable));
    return { decision: "wait", retryAfter: 1_000 };
  };
  const { s, stop } = await start(new Box({ run }), { begin });
  s.assign(on("th", 4, "turn"));
  await pass("the thread to be given up", () => s.saves.length > 0);
  assert.ok(s.calls("beginStep") > 1, "the limit ended no call that came after the answer");
  assert.deepEqual(s.ends, [{ turn: "turn", status: "failed", error: "too late" }]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});

// Until the instance is closed, nobody renews the lease.
test("the thread of a dropped turn is given back when the instance is closed, and not before", async (t) => {
  const { pass, wait } = clock(t);
  const [closing, closed] = [new Gate(), new Gate()];
  t.after(() => closed.open()); // or a failure would keep the runner from stopping
  const box = new Box({ run: (turn) => step(turn).then(() => {}) });
  const slow: Runtime = {
    name: box.name,
    version: box.version,
    capabilities: box.capabilities,
    open: async (thread, signal) => {
      const session = await box.open(thread, signal);
      return { runTurn: (turn) => session.runTurn(turn), close: () => (closing.open(), closed.passed()) };
    },
  };
  const { s, stop } = await start(slow);
  s.failNext("beginStep", ...Array<Error>(1_000).fill(unreachable));
  s.assign(on("th", 4, "turn"));
  await pass("the instance to close", () => closing.opened);
  const beats = s.calls("heartbeat");
  await wait(2 * longTTL);
  assert.deepEqual([s.calls("heartbeat") - beats, s.saves], [0, []]);
  closed.open();
  await pass("the thread to be given back", () => s.saves.length > 0);
  assert.deepEqual([s.ends, s.saves], [[], [dropped]]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});

test("somebody else has the thread when it is given back", async (t) => {
  const { pass, wait } = clock(t);
  const box = new Box({ run: async (turn) => (turn.id === "next" ? undefined : void (await step(turn))) });
  const saveRefs = (l: { epoch: bigint }) => {
    if (l.epoch === 4n) throw new BotcoreError("lease_lost");
  };
  const { s, stop } = await start(box, { saveRefs });
  s.failNext("beginStep", ...Array<Error>(1_000).fill(unreachable));
  s.assign(on("th", 4, "turn"));
  await pass("the thread to be given back", () => s.saves.length > 0);
  await wait(longTTL / 4);
  assert.deepEqual([s.ends, s.saves], [[], [dropped]], "it was tried again");
  s.assign(on("th", 5, "next"));
  await pass("the next turn to end", () => s.ends.length > 0);
  assert.deepEqual(s.ends, [{ turn: "next", status: "done" }]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});

test("a step that the runtime didn't wait for stores nothing once the thread is given back", async (t) => {
  const { pass, wait } = clock(t);
  const [begun, back] = [new Gate(), new Gate()];
  let [told, thrown]: unknown[] = [];
  const run = async (turn: Turn) => {
    const slow = turn.step("slow", "pure", async (s) => {
      begun.open();
      await untilStopped(s.signal).catch((err: unknown) => (told = err));
      await back.passed();
      return 1;
    });
    slow.catch((err: unknown) => (thrown = err));
    await begun.passed();
    s.failNext("beginStep", ...Array<Error>(1_000).fill(unreachable));
    await step(turn);
  };
  const { s, stop } = await start(new Box({ run }));
  s.assign(on("th", 4, "turn"));
  await pass("the thread to be given back", () => s.saves.length > 0);
  assert.ok(told, "the step was not told to stop");
  await wait(1_000); // until the runner has let go
  back.open();
  await pass("the step to end", () => thrown !== undefined);
  assert.deepEqual([s.ends, s.saves, s.commits], [[], [dropped], []]);
  let over = false;
  void stop().finally(() => (over = true));
  await pass("the runner to stop", () => over);
});
