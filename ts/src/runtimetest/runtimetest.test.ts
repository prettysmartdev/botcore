import assert from "node:assert/strict";
import { after, test } from "node:test";

import { custom, hasCode } from "../runtime/index.js";
import { TransportError } from "../core/index.js";
import type { Capabilities, Runtime, Session, Thread, Turn } from "../runtime/index.js";
import { Botcore, threadId } from "./botcore.js";
import { start as startThread } from "./index.js";
import type { End, TestConfig, TestThread } from "./index.js";

const all = { replay: true, steer: true, park: true };
const open: TestThread[] = [];

async function start(runtime: Runtime, config?: TestConfig): Promise<TestThread> {
  const th = await startThread(runtime, config);
  open.push(th);
  return th;
}

after(() => Promise.all(open.map((th) => th.close())));

function wantDone(end: End): void {
  assert.equal(end.status, "done", end.error);
}

const stopped = (signal: AbortSignal) =>
  new Promise<void>((resolve) => (signal.aborted ? resolve() : signal.addEventListener("abort", () => resolve())));

/** Counts the turns of an instance, and keeps the count in a ref when it is paused. */
class Counter implements Runtime {
  readonly name = "counter";
  readonly capabilities = {};
  readonly calls: string[] = [];
  #deletes = 0;

  open(thread: Thread): Session {
    let count = thread.refs.count?.value ?? "";
    this.calls.push(`open ${count}`);
    return {
      runTurn: () => void (count += "I"),
      pause: () => (this.calls.push("pause"), { count }),
      close: () => void this.calls.push("close"),
    };
  }

  deleted(thread: Thread): void {
    this.calls.push(`deleted ${thread.refs.count?.value}`);
    if (++this.#deletes === 1) throw new Error("try again");
  }
}

test("instances and refs", async () => {
  const c = new Counter();
  const th = await start(c, { refs: { count: "-" } });
  wantDone(await th.wait(th.submit("one")));
  wantDone(await th.wait(th.submit("two"))); // on the same instance
  await th.stop();
  assert.deepEqual(th.refs().count, { value: "-II", seq: th.events().length });

  const queued = th.submit("three");
  th.startRunner(c);
  wantDone(await th.wait(queued));
  await th.kill(); // nothing is saved
  th.startRunner(c);
  wantDone(await th.wait(th.submit("four")));
  await th.delete();
  const want = ["open -", "pause", "close", "open -II", "close", "open -II", "close", "deleted -II", "deleted -II"];
  assert.deepEqual(c.calls.slice(0, want.length), want);
});

test("open sees the lease length", async () => {
  let thread: Thread | undefined;
  const th = await start({ name: "agent", capabilities: {}, open: (t) => ((thread = t), { runTurn: () => {} }) });
  wantDone(await th.wait(th.submit("go")));
  assert.equal(thread?.leaseTtl, 5_000);
});

test("the idle timeout", async () => {
  const th = await start(new Counter(), { idleTimeout: -1 });
  for (let i = 0; i < 2; i++) {
    wantDone(await th.wait(th.submit("go")));
    await th.waitReleased();
  }
  assert.equal(th.refs().count?.value, "II");
});

test("another runner takes over", async () => {
  let holding!: () => void;
  const held = new Promise<void>((resolve) => (holding = resolve));
  let first = true;
  const errors: unknown[] = [];
  const rt = custom("agent", all, async (turn) => {
    const got = await turn.step("stored", "pure", (step) => {
      step.emit("note", "", 1);
      step.setRef("r", "v");
      return "x";
    });
    assert.equal(got, "x");
    try {
      await turn.step("pay", "once", async (step) => {
        holding();
        await stopped(step.signal);
        return "paid"; // too late: the thread has another owner
      });
    } catch (err) {
      errors.push(err);
      if (first) {
        first = false;
        throw err;
      }
    }
    await turn.step("after", "pure", (step) => step.attempt);
  });
  const th = await start(rt);
  const turn = th.submit("go");
  await held;
  await th.kill();
  th.startRunner(rt);
  wantDone(await th.wait(turn));

  assert.ok(hasCode(errors[0], "lease_lost"));
  assert.ok(hasCode(errors[1], "outcome_unknown"));
  assert.deepEqual(th.steps(turn), [
    { key: "stored", kind: "step", effect: "pure", state: "done", attempts: 1, result: "x" },
    { key: "pay", kind: "step", effect: "once", state: "unknown", attempts: 1 },
    { key: "after", kind: "step", effect: "pure", state: "done", attempts: 1, result: 1 },
  ]);
  const events = th.events();
  assert.deepEqual(events.map((e) => e.type), ["turn.started", "note", "turn.started", "step.unknown", "turn.ended"]);
  assert.deepEqual(events.map((e) => e.seq), [1, 2, 3, 4, 5]);
  assert.deepEqual(th.refs().r, { value: "v", seq: 2 });
  assert.deepEqual((await th.waitEvent(turn, "turn.started")).data, { attempt: 1, input: [{ role: "user", text: "go" }] });
});

test("a ref can have any name", async () => {
  const names = ["__proto__", "constructor", "toString", " ", "", "Ünï.çødé"];
  const given = Object.fromEntries(names.map((name) => [name, `config ${name}`]));
  const seen: Record<string, string | undefined>[] = [];
  const rt: Runtime = {
    name: "agent",
    capabilities: {},
    open(thread) {
      seen.push(Object.fromEntries(names.map((name) => [name, thread.refs[name]?.value])));
      return {
        runTurn: async (turn) => void (await turn.step("s", "pure", (step) => names.forEach((name) => step.setRef(name, `step ${name}`)))),
      };
    },
  };
  const th = await start(rt, { refs: given, idleTimeout: -1 });
  wantDone(await th.wait(th.submit("go")));
  await th.waitReleased();
  wantDone(await th.wait(th.submit("again")));
  const stored = Object.fromEntries(names.map((name) => [name, `step ${name}`]));
  assert.deepEqual(seen, [given, stored]);
  assert.deepEqual(Object.fromEntries(Object.entries(th.refs()).map(([name, ref]) => [name, ref.value])), stored);
});

for (const stopping of [true, false]) {
  test(`a runtime without replay whose runner ${stopping ? "stops" : "is killed"}`, async () => {
    let running!: () => void;
    const begun = new Promise<void>((resolve) => (running = resolve));
    const rt = custom("agent", {}, async (turn) => {
      if (turn.input[0]!.text === "next") return;
      running();
      await stopped(turn.signal);
      turn.signal.throwIfAborted();
    });
    const th = await start(rt);
    const [first, second] = [th.submit("go"), th.submit("next")];
    await begun;
    await (stopping ? th.stop() : th.kill());
    th.startRunner(rt);
    assert.match((await th.wait(first)).error!, /can't replay/);
    wantDone(await th.wait(second));
  });
}

test("a turn that a stopping runner never began", async () => {
  let running!: () => void;
  const begun = new Promise<void>((resolve) => (running = resolve));
  const rt = custom("agent", {}, async (turn) => {
    if (turn.input[0]!.text === "next") return;
    running();
    await stopped(turn.signal);
  });
  const th = await start(rt);
  const [first, second] = [th.submit("go"), th.submit("next")];
  await begun;
  await th.stop();
  wantDone(await th.wait(first));
  th.startRunner(rt);
  wantDone(await th.wait(second));
  // The runner that stopped was offered it and didn't accept it.
  const starts = th.events().filter((e) => e.turn === second && e.type !== "turn.ended");
  assert.deepEqual(starts.map((e) => [e.type, (e.data as { attempt: number }).attempt]), [["turn.started", 1]]);
});

test("a turn that was accepted and never began", async () => {
  let opening!: () => void;
  const begun = new Promise<void>((resolve) => (opening = resolve));
  const stuck: Runtime = {
    name: "agent",
    capabilities: {},
    open: async (_, signal) => (opening(), await stopped(signal), Promise.reject(new Error("too late"))),
  };
  const th = await start(stuck);
  const turn = th.submit("go");
  await begun;
  await th.stop();
  await th.waitEvent(turn, "turn.requeued"); // so its first start isn't left open in the log
  th.startRunner(custom("agent", {}, () => {}));
  wantDone(await th.wait(turn));
});

const asker = (capabilities: Capabilities) =>
  custom("agent", capabilities, async (turn) => turn.setResult(await turn.ask("ok?", { text: "Deploy?" })));

test("questions", async (t) => {
  await t.test("parks", async () => {
    const th = await start(asker(all));
    const turn = th.submit("go");
    assert.deepEqual(await th.question(turn), { key: "ok?", question: { text: "Deploy?" } });
    await th.waitReleased();
    await th.stop();
    th.answer(turn, "ok?", "yes");
    th.startRunner(asker(all));
    assert.deepEqual(await th.wait(turn), { status: "done", result: "yes" });
    assert.throws(() => th.answer(turn, "ok?", "again"));
  });
  await t.test("waits", async () => {
    const th = await start(asker({}));
    const turn = th.submit("go");
    th.answer(turn, (await th.question(turn)).key, 7);
    assert.deepEqual(await th.wait(turn), { status: "done", result: 7 });
  });
  await t.test("waits too long", async () => {
    const th = await start(asker({}), { askLimit: 20 });
    const turn = th.submit("go");
    const end = await th.wait(turn);
    const error = "nobody answered within the limit of 20ms";
    assert.equal(end.status, "failed");
    assert.ok(end.error!.includes(error), end.error);
    // Whoever shows the question learns from the log that it is closed.
    const { stepKey, data } = await th.waitEvent(turn, "question.expired");
    assert.deepEqual({ stepKey, data }, { stepKey: "ok?", data: { key: "ok?", error } });
  });
  await t.test("cancelled", async () => {
    for (const capabilities of [{}, all]) {
      const th = await start(asker(capabilities));
      const turn = th.submit("go");
      await th.question(turn);
      th.cancel(turn);
      assert.equal((await th.wait(turn)).status, "cancelled");
    }
  });
});

test("jobs", async () => {
  const rt = custom("agent", all, async (turn) => {
    turn.send("mail", "bye", "all done");
    await turn.step("s", "pure", (step) => step.send(turn.input[0]!.text, "", 1));
  });
  const th = await start(rt);
  const turn = th.submit("log");
  wantDone(await th.wait(turn));
  const refused = await th.wait(th.submit(""));
  assert.equal(refused.status, "failed");
  assert.match(refused.error!, /queue/);
  assert.deepEqual(th.jobs(), [
    { turn, step: "s", queue: "log", kind: "", data: 1 },
    { turn, step: "", queue: "mail", kind: "bye", data: "all done" },
  ]);
});

test("steer", async () => {
  // The turn stops at these two points until the test lets it go on.
  let at = 0;
  let pass: () => void = () => {};
  const point = () => new Promise<void>((resolve) => ((pass = resolve), at++));
  const reached = async (n: number) => {
    while (at < n) await new Promise((resolve) => setTimeout(resolve, 2));
  };
  const rt = custom("agent", all, async (turn) => {
    if (turn.input[0]!.text !== "go") return;
    await point();
    turn.setResult(await turn.steer("s1"));
    await point();
  });
  const th = await start(rt);
  const turn = th.submit("go");
  await reached(1);
  for (const text of ["left", "right"]) assert.deepEqual(th.steer(text), { turn, steered: true });
  pass();
  await reached(2);
  th.steer("too late");
  pass();
  const end = await th.wait(turn);
  assert.deepEqual(end, { status: "done", result: [{ role: "user", text: "left" }, { role: "user", text: "right" }] });
  wantDone(await th.wait("turn-2")); // the input that came too late
  assert.deepEqual(th.steer("nothing runs"), { turn: "turn-3", steered: false });
});

test("children", async (t) => {
  const agent = (capabilities: Capabilities) =>
    custom("agent", capabilities, async (turn: Turn) => {
      const input = turn.input[0]!;
      if (input.role === "child") return turn.setResult(JSON.parse(input.text));
      const id = await turn.spawn("c", { bot: "helper", input: "work" });
      try {
        turn.setResult((await turn.join([id]))[0]!.result);
      } catch (err) {
        if (capabilities.park || !hasCode(err, "invalid")) throw err;
      }
    });
  for (const [name, capabilities, last, want] of [
    ["join", all, "turn-1", 42],
    ["as a turn", {}, "turn-2", { thread_id: "child-1", status: "done", result: 42 }],
  ] as const) {
    await t.test(name, async () => {
      const th = await start(agent(capabilities));
      const turn = th.submit("go");
      await th.waitEvent(turn, "child.spawned");
      assert.deepEqual(th.children(), [{ id: "child-1", turn, key: "c", bot: "helper", input: "work", refs: {} }]);
      if (last !== turn) wantDone(await th.wait(turn));
      th.endChild("child-1", { status: "done", result: 42 });
      assert.deepEqual((await th.wait(last)).result, want);
    });
  }
});

// As botcore does for a runner whose token doesn't allow the child's runtime. The runtime can go
// on, or fail with the error.
test("spawns are refused", async (t) => {
  for (const [name, spawns, child, denied] of [
    ["all by default", undefined, { runtime: "helper" }, ""],
    ["a bot by default", undefined, { bot: "helper" }, ""],
    ["listed", ["helper"], { runtime: "helper" }, ""],
    ["a listed bot", ["helper"], { bot: "helper" }, ""],
    ["its own", [], { runtime: "agent" }, ""],
    ["another", ["helper"], { runtime: "other" }, 'the runtime "other"'],
    ["another bot", ["helper"], { bot: "other" }, 'the runtime of the bot "other"'],
    ["none", [], { runtime: "helper" }, 'the runtime "helper"'],
    ["a bot named like it is", [], { bot: "agent" }, 'the runtime of the bot "agent"'],
  ] as [string, string[] | undefined, { runtime: string } | { bot: string }, string][]) {
    await t.test(name, async () => {
      const rt = custom("agent", all, async (turn) => {
        try {
          await turn.spawn("c", { ...child, input: "work" });
        } catch (err) {
          if (turn.input[0]!.text !== "go on" || !hasCode(err, "denied")) throw err;
          turn.setResult("did it alone");
        }
      });
      const th = await start(rt, spawns && { spawns });
      const turn = th.submit("go");
      const end = await th.wait(turn);
      if (!denied) {
        wantDone(end);
        assert.equal(th.children().length, 1);
        return;
      }
      assert.deepEqual(end, { status: "failed", error: `denied: spawn "c": ${denied} may not be spawned by this runner` });
      assert.deepEqual([th.children(), th.steps(turn)], [[], []]);
      wantDone(await th.wait(th.submit("go on")));
    });
  }
});

test("history and refusals", async () => {
  const rt = custom("agent", all, async (turn) => {
    await assert.rejects(turn.step("bad", "pure", (step) => step.emit("turn.fake", "")), (err) => hasCode(err, "invalid"));
    await assert.rejects(turn.step("bad", "pure", (step) => step.setRef("big", "x".repeat(4097))), (err) => hasCode(err, "invalid"));
    let n = 0;
    for await (const _ of turn.history()) n++;
    turn.setResult(n);
  });
  const th = await start(rt);
  for (let i = 0; i < 60; i++) wantDone(await th.wait(th.submit("go")));
  // The start, the second run of the step and the end of each turn before, and two of the last.
  assert.equal((await th.wait(th.submit("go"))).result, 182);
});

// The stand-in lets a runner read what botcore does: the thread under its lease and the children.
test("a read needs the lease", async () => {
  const b = new Botcore("agent", { scope: ["acme"], refs: {}, askLimit: 1000 });
  const stop = new AbortController();
  try {
    b.addRunner("r");
    b.submit([{ role: "user", text: "go" }]);
    const hello = { runnerId: "r", maxTurns: 1, runtimes: [{ name: "agent", version: "", replay: true, steer: false, park: false }] };
    let offer;
    for await (const n of b.work(stop.signal, hello)) if ((offer = n.offer)) break;
    assert.ok(offer);
    const lease = offer.lease;
    await b.acceptTurn(lease, { turn: offer.turn, runtime: hello.runtimes[0]! });
    b.children.push({ id: "child-1", turn: "", key: "c", runtime: "helper", input: "", refs: {} });
    assert.equal((await b.listEvents(lease, threadId, 0, 0)).events.length, 1);
    assert.deepEqual(await b.listEvents(lease, "child-1", 0, 0), { events: [], lastSeq: 0 });
    const refused = (l: typeof lease | undefined, thread: string, code: Parameters<typeof hasCode>[1]) =>
      assert.rejects(b.listEvents(l, thread, 0, 0), (err) => hasCode(err, code));
    await refused(lease, "thread-2", "not_found");
    await refused(undefined, threadId, "denied");
    await refused({ ...lease, epoch: lease.epoch + 1n }, threadId, "lease_lost");
    await refused({ ...lease, runnerId: "s" }, threadId, "lease_lost");
  } finally {
    stop.abort();
    b.close();
  }
});

test("a runner that can't start fails the test", async () => {
  const rt = custom("agent", {}, () => {});
  const th = await start(rt, { pauseTimeout: -1 });
  await assert.rejects(th.wait(th.submit("go")), (err) => hasCode(err, "invalid"));
  await assert.rejects(th.stop(), (err) => hasCode(err, "invalid"));
});

// An error that says that botcore couldn't be reached names the address that was tried. Everyone
// who can read the thread sees a turn's error and a step's, so only a fixed text is stored of it.
test("an error that botcore couldn't be reached is stored without the address", async () => {
  const unreached = () =>
    new Error('storing the result of step "k": failed', {
      cause: new TransportError("unavailable: connect ECONNREFUSED 10.1.2.3:8443"),
    });
  const runtime = custom("agent", {}, async (turn) => {
    if (turn.input[0]!.text !== "step") throw unreached();
    await assert.rejects(
      turn.step("once", "once", () => Promise.reject(unreached())),
      { message: /can't reach botcore$/ },
    );
  });
  const th = await start(runtime);
  assert.deepEqual(await th.wait(th.submit("turn")), { status: "failed", error: "can't reach botcore" });
  const turn = th.submit("step");
  wantDone(await th.wait(turn));
  assert.deepEqual(
    th.steps(turn).map((s) => s.error),
    ["can't reach botcore"],
  );

  // Any other error is stored as it is.
  const other = await start(custom("agent", {}, () => Promise.reject(new Error("the agent at 10.1.2.3 said no"))));
  assert.equal((await other.wait(other.submit("turn"))).error, "the agent at 10.1.2.3 said no");
});
