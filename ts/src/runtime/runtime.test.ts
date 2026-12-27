import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError, sleep } from "../core/index.js";
import type { Outcome } from "../wire/index.js";
import { plain, Server, state, unreachable, until } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { Box, clock, done, Gate, longTTL, on, runTurn, start, untilStopped, warm } from "./harness.test.js";
import { custom, hasCode, run, StepError } from "./index.js";
import type { Config, Thread, Turn } from "./index.js";

const value = (json: string): Outcome => ({ decision: "done", result: { value: json } });
const code = (want: Parameters<typeof hasCode>[1]) => (err: unknown) => hasCode(err, want);

test("an assignment reaches the runtime", async () => {
  let thread: Thread | undefined;
  let turn: Turn | undefined;
  const box = new Box({
    open: (th) => void (thread = th),
    run: (t) => {
      turn = t;
      t.setResult({ n: 1 });
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.deepEqual(s.ends, [{ ...done, result: `{"n":1}` }]);
  const refs = { box: { value: "b1", seq: 5 } };
  assert.deepEqual(thread, { id: "th", scope: ["acme"], lastSeq: 9, epoch: 4, leaseTtl: longTTL, refs });
  assert.equal(turn?.id, "turn");
  assert.deepEqual(turn?.input, [{ role: "user", text: "hi" }]);
  assert.deepEqual(s.hellos, [
    { runnerId: "r1", maxTurns: 3, runtimes: [{ name: "agent", version: "v7", replay: true, steer: true, park: false }] },
  ]);
});

// Only an accepted turn has started, and only the answer to that says what there is to do.
test("a turn is accepted before the runtime is called", async () => {
  const [accepting, answer] = [new Gate(), new Gate()];
  const box = new Box({ run: (turn) => turn.setResult(turn.input[0]!.text) });
  const { s } = await start(box, {
    accept: async () => {
      accepting.open();
      await answer.passed();
      const assignment = on("th", 4, "turn");
      assignment.turn.input = [{ role: "user", text: "from the answer" }];
      return { assignment };
    },
  });
  s.assign(on("th", 4, "turn"));
  await accepting.passed();
  assert.deepEqual(box.calls, []);
  answer.open();
  await box.closed();
  const runtime = { name: "", version: "v7", replay: true, steer: true, park: false };
  assert.deepEqual(s.accepts, [{ turn: "turn", runtime }]);
  assert.deepEqual(s.ends, [{ ...done, result: `"from the answer"` }]);
});

test("the answer to an accept is lost", async () => {
  const box = new Box();
  let lost = 0;
  const { s } = await start(box, {
    accept: () => {
      if (++lost <= 2) throw unreachable; // it was started all the same
      return { assignment: on("th", 4, "turn") };
    },
  });
  s.assign(on("th", 4, "turn"));
  await box.expect("open th", "run turn", "pause th", "close th");
  assert.deepEqual(s.accepts.map((a) => a.turn), ["turn", "turn", "turn"]);
  assert.deepEqual(s.ends, [done]);
});

test("a step runs and is stored", async () => {
  const s = await runTurn({}, async (turn) => {
    let calls = 0;
    // The second time, the stored result comes back.
    for (let i = 0; i < 2; i++) {
      const got = await turn.step("s1", "idempotent", async (step) => {
        calls++;
        assert.equal(step.attempt, 1);
        assert.equal(step.idempotencyKey, "turn/s1");
        step.emit("note", "m1", { a: "b" });
        step.emit("empty", "");
        step.setRef("box", "b2");
        const job = { n: 7 };
        step.send("mail", "welcome", job);
        job.n = 8; // too late to count
        step.send("log", "");
        step.text("héllo ");
        step.text("wörld");
        return { list: [1, 2], left: undefined, big: 5n };
      });
      assert.deepEqual(got, { list: [1, 2], big: 5 });
    }
    assert.equal(calls, 1);
    assert.equal(await turn.step("nothing", "pure", () => {}), null);
  });
  assert.deepEqual(s.commits[0], {
    turn: "turn",
    key: "s1",
    result: { value: `{"list":[1,2],"big":5}` },
    events: [{ type: "note", id: "m1", data: `{"a":"b"}` }, { type: "empty", id: "", data: "null" }],
    refs: { box: "b2" },
    outbox: [{ queue: "mail", kind: "welcome", data: `{"n":7}` }, { queue: "log", kind: "", data: "null" }],
  });
  assert.deepEqual(s.commits[1]?.result, { value: "null" });
  assert.deepEqual(s.texts, [{ key: "s1", offset: 0, text: "héllo wörld" }]);
  assert.deepEqual(s.begins[0]?.step, { kind: "step", effect: "idempotent" });
  assert.deepEqual(s.leases[0], { thread: "th", epoch: 4n, runnerId: "r1" });
  assert.deepEqual(s.ends, [done]);
});

// A turn's jobs go with its end if that is a good one. A job that can't be encoded fails what it
// was added to.
test("jobs of a turn", async (t) => {
  const outbox = [{ queue: "mail", kind: "bye", data: `{"n":1}` }, { queue: "log", kind: "", data: "null" }];
  for (const [name, end, run] of [
    ["done", { ...done, outbox }, () => {}],
    ["failed", { turn: "turn", status: "failed", error: "no" }, () => Promise.reject(new Error("no"))],
    [
      "bad job",
      {
        turn: "turn",
        status: "failed",
        error: `encoding the turn's result: JSON can't carry NaN\nencoding a job for queue "log": JSON can't carry a function`,
      },
      (turn: Turn) => (turn.setResult(NaN), turn.send("log", "", () => {})),
    ],
    [
      "bad job in a step",
      { turn: "turn", status: "failed", error: `encoding a job for queue "mail": JSON can't carry a function` },
      (turn: Turn) => turn.step("s", "pure", (step) => step.send("mail", "", () => {})),
    ],
  ] as const) {
    await t.test(name, async () => {
      const s = await runTurn({}, async (turn) => {
        turn.send("mail", "bye", { n: 1 });
        turn.send("log", "");
        await run(turn);
      });
      assert.deepEqual(s.ends, [end]);
    });
  }
});

test("text is sent while the step runs", async () => {
  const box = new Box({
    run: async (turn) => {
      await turn.step("s1", "pure", async (step) => {
        step.text("café \ud83d"); // half of an emoji
        await until("the first text", () => s.texts.length === 1);
        step.text("\ude00 \ud83d\0!");
      });
    },
  });
  const { s } = await start(box);
  s.failNext("streamText", plain); // sent again from the same place
  s.assign(on("th", 4, "turn"));
  await box.closed();
  // The step may end before the answer to the first piece arrives. Then it is sent once more, with
  // what came since.
  const whole = Buffer.from("café 😀 \ufffd\ufffd!");
  const last = s.texts.at(-1)!;
  assert.deepEqual(s.texts[0], { key: "s1", offset: 0, text: "café " });
  assert.ok(last.offset === 0 || last.offset === 6, `the last piece starts at ${last.offset}`);
  assert.equal(last.text, whole.toString("utf8", last.offset));
  assert.deepEqual(s.ends, [done]);
});

test("live readers get text at once and without repeats, and it is stored all the same", async () => {
  const box = new Box({
    run: async (turn) => {
      await turn.step("s1", "pure", async (step) => {
        for (const [i, chunk] of ["caf\u00e9 \ud83d", "\ude00 ", "for two"].entries()) {
          step.text(chunk);
          await until("early text", () => s.early.length === i + 1);
        }
      });
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  for (const pieces of [s.early, s.texts]) {
    let all = "";
    for (const p of pieces) {
      assert.equal(p.offset, Buffer.byteLength(all));
      all += p.text;
    }
    assert.equal(all, "café 😀 for two");
  }
  assert.deepEqual(s.ends, [done]);
});

test("botcore learns that a step runs again in one turn", async () => {
  // The text of the first run doesn't count then.
  const box = new Box({
    run: async (turn) => {
      await assert.rejects(turn.step("s1", "pure", () => { throw new Error("try again"); }));
      await turn.step("s1", "pure", () => 1);
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.deepEqual(s.begins.map((b) => b.rerun), [undefined, true]);
  assert.deepEqual(s.ends, [done]);
});

test("the outcomes of a step", async () => {
  const hooks: Hooks = {
    begin: ({ key }) => {
      switch (key) {
        case "stored":
          return value(`{"id":9007199254740993}`);
        case "failed":
          return { decision: "done", result: { error: "boom" } };
        case "unknown":
          return { decision: "unknown" };
        case "refused":
          throw new BotcoreError("invalid", "no");
        default:
          return { decision: "other" };
      }
    },
  };
  const s = await runTurn(hooks, async (turn) => {
    const step = (key: string) => turn.step<unknown>(key, "once", () => assert.fail("the step ran"));
    assert.deepEqual(await step("stored"), { id: 9007199254740993n });
    await assert.rejects(step("failed"), { name: "StepError", key: "failed", detail: "boom", message: "step failed failed: boom" });
    await assert.rejects(step("unknown"), code("outcome_unknown"));
    await assert.rejects(step("refused"), code("invalid"));
    await assert.rejects(step("from the future"), code("internal"));
  });
  assert.deepEqual(s.ends, [done]);
});

test("the failure of a once step is stored and replayed", async () => {
  const s = await runTurn({}, async (turn) => {
    let calls = 0;
    const messages: string[] = [];
    for (let i = 0; i < 2; i++) {
      await assert.rejects(
        turn.step("pay", "once", (step) => {
          calls++;
          step.emit("paid", "");
          step.setRef("a", "b");
          throw new Error("card refused");
        }),
        (err) => err instanceof StepError && !!messages.push(err.message),
      );
    }
    assert.equal(calls, 1);
    assert.equal(messages[0], messages[1]);
  });
  assert.deepEqual(s.commits, [{ turn: "turn", key: "pay", result: { error: "card refused" }, events: [], refs: {}, outbox: [] }]);
  assert.deepEqual(s.ends, [done]);
});

// The work of a step is done when botcore refuses to store what came of it. A once step then stores
// that, instead of leaving its outcome unknown.
test("a result that botcore refuses", async () => {
  const commit: Hooks["commit"] = ({ result }) => {
    if ("value" in result) throw new BotcoreError("invalid", "a zero byte");
  };
  const s = await runTurn({ commit }, async (turn) => {
    const step = (effect: "idempotent" | "once") => turn.step(effect, effect, (step) => (step.send("mail", "", 1), "a\0b"));
    await assert.rejects(step("idempotent"), code("invalid"));
    const detail = "the work was done, but what came of it can't be stored: a zero byte";
    for (let i = 0; i < 2; i++) await assert.rejects(step("once"), { name: "StepError", detail });
  });
  const error = "the work was done, but what came of it can't be stored: a zero byte";
  assert.deepEqual(s.commits, [{ turn: "turn", key: "once", result: { error }, events: [], refs: {}, outbox: [] }]);
  assert.deepEqual(s.ends, [done]);
});

test("other failures are not stored", async () => {
  const boom = new Error("boom");
  const s = await runTurn({}, async (turn) => {
    for (const effect of ["pure", "idempotent"] as const) {
      await assert.rejects(turn.step("s", effect, () => Promise.reject(boom)), boom);
    }
    await assert.rejects(turn.step("bad event", "pure", (step) => step.emit("x", "", () => 1)), /encoding event "x"/);
    await assert.rejects(turn.step("bad result", "pure", () => NaN), code("invalid"));
  });
  assert.deepEqual(s.commits, []);
  assert.deepEqual(s.ends, [done]);
});

// botcore answers "run" again under the same lease, because the first answer may have been
// lost. That must not run a once step twice.
test("a once step never runs twice in a turn", async (t) => {
  const { pass } = clock(t);
  const box = new Box({
    run: async (turn) => {
      // Both times the work was done and nobody knows what is stored.
      for (const key of ["pay", "break"]) {
        let calls = 0;
        const work = () => {
          calls++;
          if (key === "break") throw new Error("card declined");
        };
        for (let i = 0; i < 2; i++) await assert.rejects(turn.step(key, "once", work), code("outcome_unknown"));
        assert.equal(calls, 1);
      }
    },
  });
  const { s, stop } = await start(box, { commit: () => Promise.reject(new BotcoreError("internal")) });
  s.assign(on("th", 4, "turn"));
  await pass("the instance to close", () => box.calls.includes("close th")); // botcore gets a minute for each, to recover
  assert.deepEqual(s.ends, [done]);
  await stop();
});

test("the answer to a commit is lost", async () => {
  let lost = false;
  const s: Server = await runTurn({ commit: () => (lost ? undefined : ((lost = true), Promise.reject(unreachable))) }, async (turn) => {
    assert.equal(await turn.step("pay", "once", () => "paid"), "paid");
  });
  assert.equal(s.calls("commitStep"), 2);
  assert.deepEqual(s.ends, [done]);
});

test("ask parks", async () => {
  let parked = false;
  const s = await runTurn({ begin: () => ({ decision: "parked" }) }, async (turn) => {
    try {
      await turn.ask("ok?", { text: "Deploy?", data: { n: 1 } });
    } catch (err) {
      assert.ok(hasCode(err, "parked"));
      assert.ok(hasCode(turn.signal.reason, "parked"));
      parked = true;
      throw new Error("asking", { cause: err });
    }
  });
  assert.deepEqual(s.begins, [
    { turn: "turn", key: "ok?", step: { kind: "ask", question: `{"text":"Deploy?","data":{"n":1}}` } },
  ]);
  assert.ok(parked);
  assert.deepEqual(s.ends, [], "a parked turn was ended");
});

test("ask waits", async () => {
  let n = 0;
  const begin = () => (++n < 3 ? ({ decision: "wait", retryAfter: 5 } as const) : value(`{"yes":true}`));
  const s = await runTurn({ begin }, async (turn) => {
    assert.deepEqual(await turn.ask("ok?", { text: "Deploy?" }), { yes: true });
  });
  assert.equal(s.begins.length, 3);
  assert.deepEqual(s.begins[0]?.step, { kind: "ask", question: `{"text":"Deploy?"}` });
  assert.deepEqual(s.ends, [done]);
});

test("spawn and join", async () => {
  const hooks: Hooks = {
    begin: ({ step }) =>
      value(
        step.kind === "join"
          ? `[{"thread_id":"c1","status":"done","result":{"n":1}},{"thread_id":"c2","status":"failed","error":"boom"},` +
              `{"thread_id":"c3","status":"cancelled","result":null}]`
          : `{"thread_id":"c1"}`,
      ),
  };
  const s = await runTurn(hooks, async (turn) => {
    assert.equal(await turn.spawn("child", { runtime: "other", input: "go", refs: { a: "b" } }), "c1");
    await turn.spawn("bot", { bot: "helper", input: "go" });
    const got = await turn.join(["c1", "c2", "c3"]);
    assert.deepEqual(got[0], { thread: "c1", result: { n: 1 } });
    assert.match(got[1]!.error!.message, /boom/);
    assert.ok(hasCode(got[2]!.error, "cancelled"));
    await turn.join(["c1", "c2", "c3"]);
    await turn.join(["c3", "c2", "c1"]);
    assert.deepEqual(await turn.join([]), []);
  });
  const input = [{ role: "user", text: "go" }];
  assert.deepEqual(s.begins[0]?.step, { kind: "spawn", runtime: "other", bot: "", input, refs: { a: "b" } });
  assert.deepEqual(s.begins[1]?.step, { kind: "spawn", runtime: "", bot: "helper", input, refs: {} });
  assert.deepEqual(s.begins[2]?.step, { kind: "join", threads: ["c1", "c2", "c3"] });
  const keys = s.begins.slice(2).map((b) => b.key);
  // The key that the Go SDK computes for the same threads.
  assert.deepEqual(keys, ["join/23a2b13277496386", "join/23a2b13277496386", keys[2]]);
  assert.notEqual(keys[2], keys[0]);
  assert.deepEqual(s.ends, [done]);
});

test("steer", async () => {
  const left = [{ role: "user", text: "left" }];
  const s = await runTurn({ begin: ({ key }) => value(key === "s1" ? JSON.stringify(left) : "[]") }, async (turn) => {
    assert.deepEqual(await turn.steer("s1"), left);
    assert.deepEqual(await turn.steer("s2"), []);
  });
  assert.deepEqual(s.begins, [
    { turn: "turn", key: "s1", step: { kind: "steer" } },
    { turn: "turn", key: "s2", step: { kind: "steer" } },
  ]);
  assert.deepEqual(s.ends, [done]);
});

test("a lease that is lost at a read of the history ends the turn", async () => {
  const box = new Box({
    run: async (turn) => {
      await assert.rejects(async () => {
        for await (const _ of turn.history());
      }, code("lease_lost"));
      assert.ok(turn.signal.aborted);
      assert.ok(code("lease_lost")(turn.signal.reason));
    },
  });
  const { s } = await start(box);
  s.failNext("listEvents", new BotcoreError("lease_lost"));
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.deepEqual(s.ends, []);
});

test("history reads all pages", async () => {
  const box = new Box({
    run: async (turn) => {
      const seqs = [];
      for await (const e of turn.history(1)) seqs.push(e.seq);
      assert.deepEqual(seqs, [2, 3, 4, 5]);
      for await (const e of turn.history()) {
        assert.deepEqual(e, s.events[0]);
        break;
      }
      for (const lease of s.reads) assert.deepEqual(lease, { thread: "th", epoch: 4n, runnerId: "r1" });
      assert.ok(s.reads.length > 0);
      s.failNext("listEvents", new BotcoreError("denied"));
      await assert.rejects(async () => {
        for await (const _ of turn.history());
      }, code("denied"));
    },
  });
  const { s } = await start(box);
  s.events = [1, 2, 3, 4, 5].map((seq) => ({
    thread: "th", seq, turn: "t", stepKey: "k", type: "x", id: "i", data: { n: seq }, json: `{"n": ${seq}}`, time: new Date(1e12),
  }));
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.deepEqual(s.ends, [done]);
});

test("the lease is lost on commit", async () => {
  let sawAll = false;
  const s = await runTurn({ commit: () => Promise.reject(new BotcoreError("lease_lost")) }, async (turn) => {
    await assert.rejects(turn.step("s", "pure", () => 1), code("lease_lost"));
    assert.ok(hasCode(turn.signal.reason, "lease_lost"));
    sawAll = true;
    // Even so, nothing is reported.
  });
  assert.ok(sawAll);
  assert.deepEqual(s.ends, []);
  assert.deepEqual(s.saves, []);
});

test("a heartbeat says that the lease is lost", async (t) => {
  const { pass } = clock(t);
  let reason: unknown;
  const box = new Box({ run: (turn) => untilStopped(turn.signal).catch((err) => ((reason = err), Promise.reject(err))) });
  const { s, stop } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { lost: true })] });
  s.assign(on("th", 4, "turn"));
  const took = await pass("the instance to close", () => box.calls.includes("close th"));
  assert.ok(took < longTTL / 2, `it took ${took} ms, so the runner stopped by itself`);
  assert.ok(hasCode(reason, "lease_lost"));
  assert.deepEqual(s.ends, []);
  await stop();
});

test("a cancel by heartbeat", async (t) => {
  const { pass } = clock(t);
  const box = new Box({ run: (turn) => untilStopped(turn.signal) });
  const { s, stop } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { cancelled: "turn" })] });
  s.assign(on("th", 4, "turn"));
  await pass("the instance to close", () => box.calls.includes("close th"));
  assert.deepEqual(s.ends, [{ turn: "turn", status: "cancelled" }]);
  await stop();
});

test("a cancel by notice", async () => {
  const running = new Gate();
  let reason: unknown;
  const box = new Box({
    run: async (turn) => {
      running.open();
      await untilStopped(turn.signal).catch((err) => (reason = err));
      throw new Error("stopped");
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await running.passed();
  s.cancel("th", "an earlier turn");
  s.cancel("another thread", "turn");
  s.cancel("th", "turn");
  await box.closed();
  assert.ok(hasCode(reason, "cancelled"));
  assert.deepEqual(s.ends, [{ turn: "turn", status: "cancelled" }]);
});

// A cancel doesn't throw away work that was finished, and doesn't record work that was cut
// short as failed.
test("steps around a cancel", async () => {
  const box = new Box({
    run: async (turn) => {
      let begun = 0;
      const steps = Promise.all([
        turn.step("finished", "once", async (step) => {
          begun++;
          await untilStopped(step.signal).catch(() => {});
          return "paid";
        }),
        assert.rejects(turn.step("cut short", "once", (step) => (begun++, untilStopped(step.signal))), code("cancelled")),
        // As a library does that gives no reason.
        assert.rejects(
          turn.step("aborted", "once", async (step) => {
            begun++;
            await untilStopped(step.signal).catch(() => {});
            throw new DOMException("aborted", "AbortError");
          }),
          code("cancelled"),
        ),
      ]);
      await until("the steps", () => begun === 3);
      s.cancel("th", "turn");
      await steps;
      throw turn.signal.reason;
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  assert.deepEqual(s.commits.map((c) => [c.key, c.result]), [["finished", { value: `"paid"` }]]);
  assert.deepEqual(s.ends, [{ turn: "turn", status: "cancelled" }]);
});

test("a call can be ended early by itself", async () => {
  const s = await runTurn({ begin: () => ({ decision: "wait", retryAfter: 60_000 }) }, async (turn) => {
    const reason = new Error("enough");
    const stop = new AbortController();
    setTimeout(() => stop.abort(reason), 20);
    await assert.rejects(turn.ask("k", { text: "?" }, { signal: stop.signal }), reason);
    assert.ok(!turn.signal.aborted);
  });
  assert.deepEqual(s.ends, [done]);
});

// Node ends the process for a rejection that nobody handles.
test("a step that nobody waits for can't take down the runner", async () => {
  let failed = false;
  const s = await runTurn({}, async (turn) => {
    void turn.step("forgotten", "pure", async (step) => {
      await untilStopped(step.signal).finally(() => (failed = true));
    });
    await turn.step("s", "pure", () => 1);
  });
  await until("the step to fail", () => failed);
  assert.deepEqual(s.ends, [done]);
});

test("heartbeats keep the lease", async (t) => {
  const { pass } = clock(t);
  const box = new Box({ run: (turn) => sleep(3 * longTTL, turn.signal) });
  const { s, stop } = await start(box);
  s.assign(on("th", 4, "turn"));
  await pass("the instance to close", () => box.calls.includes("close th"));
  assert.deepEqual(s.ends, [done]);
  await stop();
});

test("the runner stops work by itself when it can't renew the lease", async (t) => {
  const { pass } = clock(t);
  let took = 0;
  let reason: unknown;
  const box = new Box({
    run: async (turn) => {
      const begun = performance.now();
      await untilStopped(turn.signal).catch((err) => (reason = err));
      took = performance.now() - begun;
    },
  });
  const { s, stop } = await start(box, { heartbeat: () => Promise.reject(unreachable) });
  s.assign(on("th", 4, "turn"));
  await pass("the instance to close", () => box.calls.includes("close th"));
  assert.ok(hasCode(reason, "lease_lost"));
  assert.ok(took > longTTL / 2 && took < longTTL, `stopped after ${took} ms of a lease of ${longTTL}`);
  assert.deepEqual(s.ends, []);
  await stop();
});

// A heartbeat that could not extend the lease is no loss: the next one comes soon enough. But the
// runner doesn't count on it either.
test("a lease that is not renewed", async (t) => {
  await t.test("once in a while", async (t) => {
    const { pass } = clock(t);
    let beats = 0;
    const box = new Box({ run: (turn) => sleep(3 * longTTL, turn.signal) });
    const { s, stop } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { notRenewed: ++beats % 2 === 1 })] });
    s.assign(on("th", 4, "turn"));
    await pass("the instance to close", () => box.calls.includes("close th"));
    assert.deepEqual(s.ends, [done]);
    await stop();
  });
  await t.test("never", async (t) => {
    const { pass } = clock(t);
    let reason: unknown;
    const box = new Box({ run: (turn) => untilStopped(turn.signal).catch((err) => (reason = err)) });
    const { s, stop } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { notRenewed: true })] });
    s.assign(on("th", 4, "turn"));
    await pass("the instance to close", () => box.calls.includes("close th"));
    assert.ok(hasCode(reason, "lease_lost"));
    await stop();
  });
});

test("the next turn uses the same instance", async () => {
  const next: Record<string, string> = { t1: "t2", t2: "t3" };
  const box = new Box({
    run: (turn) => {
      if (turn.id === "t2") throw "oops"; // not even an Error
    },
  });
  const { s } = await start(box, { end: (e) => (next[e.turn] ? on("th", 4, next[e.turn]!) : undefined) });
  s.assign(on("th", 4, "t1"));
  await box.expect("open th", "run t1", "run t2", "run t3", "pause th", "close th");
  assert.deepEqual(s.ends, [
    { turn: "t1", status: "done" },
    { turn: "t2", status: "failed", error: "oops" },
    { turn: "t3", status: "done" },
  ]);
});

test("a turn fails", async (t) => {
  const one = async (box: Box, hooks: Hooks = {}, ends = 1) => {
    const { s } = await start(box, hooks);
    s.assign(on("th", 4, "turn"));
    await until("the turn to end", () => s.ends.length === ends);
    return s.ends.at(-1)!;
  };
  await t.test("by an error", async () => {
    const end = await one(new Box({ run: () => Promise.reject(new Error("bad \ud800 text")) }));
    assert.deepEqual(end, { turn: "turn", status: "failed", error: "bad \ufffd text" });
  });
  await t.test("in open", async () => {
    const end = await one(new Box({ open: () => Promise.reject(new Error("no box")) }));
    assert.deepEqual(end, { turn: "turn", status: "failed", error: "opening the instance: no box" });
  });
  await t.test("with a result that JSON can't carry", async () => {
    const end = await one(new Box({ run: (turn) => turn.setResult(NaN) }));
    assert.equal(end.status, "failed");
    assert.match(end.error!, /^encoding the turn's result: /);
  });
  await t.test("with a result that botcore refuses", async () => {
    const end = (e: { status: string }) => {
      if (e.status === "done") throw new BotcoreError("invalid", "too big");
      return undefined;
    };
    const got = await one(new Box({ run: (turn) => (turn.setResult("big"), turn.send("mail", "", 1)) }), { end }, 2);
    assert.deepEqual(got, { turn: "turn", status: "failed", error: "storing the turn's result: too big" });
  });
});

// The same text is in the test of the SDK for Go.
const long = "é".repeat(1000);
const cut = `${"é".repeat(450)}… (cut, it had 2000 bytes)`;
const tooLong = (text = ""): undefined => {
  if (Buffer.byteLength(text) > 1000) throw new BotcoreError("invalid", "too long");
};

test("an error that is too long for botcore is cut, and ends the turn once", async () => {
  const s = await runTurn({ end: (e) => tooLong(e.error) }, () => Promise.reject(new Error(long)));
  assert.deepEqual(s.ends, [{ turn: "turn", status: "failed", error: long }, { turn: "turn", status: "failed", error: cut }]);
});

test("the error of a once step that is too long for botcore is cut", async () => {
  const s = await runTurn({ commit: (c) => tooLong("error" in c.result ? c.result.error : undefined) }, async (turn) => {
    await assert.rejects(turn.step("pay", "once", () => Promise.reject(new Error(long))), { message: `step pay failed: ${cut}` });
  });
  assert.deepEqual(s.commits.map((c) => c.result), [{ error: cut }]);
  assert.equal(s.ends[0]!.status, "done");
});

test("stopping the runner leaves an unfinished turn to another one", async () => {
  const running = new Gate();
  const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal)) });
  const { s, stop } = await start(box);
  s.assign(on("th", 4, "turn"));
  await running.passed();
  await stop(); // returns only when run has
  assert.equal(box.calls.at(-1), "close th");
  assert.deepEqual(s.ends, []);
});

test("turns keep running while the runner reconnects", async () => {
  const [running, finish] = [new Gate(), new Gate()];
  const box = new Box({
    run: async (turn) => {
      running.open();
      await finish.passed();
      turn.signal.throwIfAborted();
    },
  });
  const { s } = await start(box);
  s.assign(on("th", 4, "turn"));
  await running.passed();
  s.failNext("work", unreachable);
  s.dropStream();
  await until("the second connection", () => s.hellos.length === 2);
  finish.open();
  await box.closed();
  assert.deepEqual(s.ends, [done]);
});

test("run refuses a wrong configuration, and reports a refusal", async () => {
  const s = await Server.start();
  const rt = custom("fn", {}, () => {});
  const good: Config = { url: s.url, token: "", runtimes: [rt] };
  for (const bad of [
    { url: "" }, { url: "nowhere" }, { url: "localhost:8080" }, { runtimes: [] }, { runtimes: [rt, rt] }, { maxThreads: -1 }, { maxThreads: 1.5 }, { maxThreads: NaN },
    { idleTimeout: NaN }, { pauseTimeout: -1 },
  ]) {
    await assert.rejects(run({ ...good, ...bad }), code("invalid"));
  }
  s.failNext("work", new BotcoreError("denied"));
  await assert.rejects(run(good), code("denied"));
  await run({ ...good, signal: AbortSignal.abort() });
  // The defaults are those for 0.
  await run({ ...good, maxThreads: 0, idleTimeout: 0, pauseTimeout: 0, signal: AbortSignal.abort() });
  await s.close();
});

test("custom makes a runtime of a function", async () => {
  const rt = { ...custom("agent", { park: true }, (turn) => turn.setResult(turn.input[0]!.text)), version: "2" };
  const { s } = await start(rt, {}, warm);
  s.assign(on("th", 4, "turn", longTTL));
  await until("the turn to end", () => s.ends.length === 1);
  assert.deepEqual(s.ends, [{ ...done, result: `"hi"` }]);
  assert.deepEqual(s.hellos[0]?.runtimes, [{ name: "agent", version: "2", replay: false, steer: false, park: true }]);
});

// A runtime may log its turn as it is.
test("a turn can be written as JSON, for a log", async () => {
  const s = await runTurn({}, async (turn) => void JSON.stringify(turn));
  assert.deepEqual(s.ends, [done]);
});
