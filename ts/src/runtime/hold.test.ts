import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError, sleep } from "../core/index.js";
import { crashed } from "../wire/index.js";
import type { Assignment, Outcome } from "../wire/index.js";
import { state, unreachable, until } from "../wiretest/index.js";
import type { Hooks, Server } from "../wiretest/index.js";
import { Box, clock, Gate, longTTL, on, start, untilStopped, warm } from "./harness.test.js";
import { makeRoom } from "./hold.js";
import type { Phase } from "./hold.js";
import { custom } from "./index.js";
import type { Thread } from "./index.js";

const internal = () => Promise.reject(new BotcoreError("internal"));
const lost = () => Promise.reject(new BotcoreError("lease_lost"));

test("a warm thread", async () => {
  // What the calls of nextTurn return, one after the other.
  const answers: (() => Promise<Assignment | undefined>)[] = [];
  const box = new Box();
  const { s, stop } = await start(box, {
    saveRefs: box.saves,
    next: async () => {
      await until("an answer", () => answers.length > 0);
      return answers.shift()!();
    },
  }, warm);
  s.assign(on("th", 4, "t1"));
  await until("the first turn to end", () => s.ends.length === 1);

  const wake = async (answer: () => Promise<Assignment | undefined>) => {
    answers.push(answer);
    const n = s.nexts.length;
    s.send({ wake: "th" });
    await until("nextTurn", () => s.nexts.length === n + 1);
  };
  s.send({ wake: "a thread it doesn't hold" });
  await wake(async () => undefined);
  await wake(internal);
  // It asks again without another wake.
  answers.push(async () => on("th", 4, "t2"));
  await until("the second turn to end", () => s.ends.length === 2);
  await box.expect("open th", "run t1", "run t2");
  await wake(async () => undefined);
  const runtime = { name: "", version: "v7", replay: true, steer: true, park: false };
  assert.deepEqual(s.nexts, [runtime, runtime, runtime, runtime]);
  assert.deepEqual(s.accepts, ["t1", "t2"].map((turn) => ({ turn, runtime })));

  await stop();
  await box.expect("open th", "run t1", "run t2", "pause th", `save th {"snap":"th"} release=true`, "close th");
});

test("a wake by heartbeat", async (t) => {
  const { pass } = clock(t);
  const box = new Box();
  const { s, stop } = await start(box, {
    heartbeat: ([l]) => [state(l!.thread, { waiting: true })],
    next: () => on("th", 4, "t2"),
  }, warm);
  s.assign(on("th", 4, "t1"));
  await pass("the second turn to end", () => s.ends.length >= 2);
  assert.deepEqual(box.calls.slice(0, 3), ["open th", "run t1", "run t2"]);
  await stop();
});

// An offer starts nothing, so if the answer that carried it is lost, the turn still waits, and the
// next heartbeat says so.
test("an offer that never arrived", async (t) => {
  const { pass } = clock(t);
  const box = new Box();
  let waiting = false;
  const { s, stop } = await start(box, {
    heartbeat: ([l]) => [state(l!.thread, { waiting })],
    next: () => ((waiting = false), on("th", 4, "t2")),
  }, warm);
  s.assign(on("th", 4, "t1"));
  await pass("some heartbeats", () => s.calls("heartbeat") >= 3);
  assert.equal(s.nexts.length, 0);
  waiting = true;
  await pass("the turn to end", () => s.ends.length === 2);
  assert.deepEqual(box.calls, ["open th", "run t1", "run t2"]);
  await stop();
});

// A thread that comes back to the runner while its last instance still closes waits for that.
test("a thread that is claimed again waits for its old instance", async (t) => {
  const [replaced, release] = [new Gate(), new Gate()];
  t.after(() => release.open()); // or a runner that fails here never stops
  const box = new Box({
    run: async (turn) => {
      if (turn.id !== "t1") return;
      await untilStopped(turn.signal).catch(() => {});
      replaced.open();
      await release.passed();
    },
  });
  const { s } = await start(box, {}, warm);
  s.assign(on("th", 1, "t1"));
  await box.expect("open th", "run t1");
  s.assign(on("th", 1, "ignored")); // no newer than the lease held
  s.assign(on("th", 2, "t2"));
  await replaced.passed();
  // An open that doesn't wait would have come before all that a later thread needs.
  await until("the second turn to be accepted", () => s.accepts.some((a) => a.turn === "t2"));
  s.assign(on("later", 1, "l1"));
  await until("the later turn to end", () => s.ends.length === 1);
  await box.expect("open th", "run t1", "open later", "run l1");
  release.open();
  await until("the second turn to end", () => s.ends.length === 2);
  await box.expect("open th", "run t1", "open later", "run l1", "close th", "open th", "run t2");
});

test("the idle timeout", async (t) => {
  for (const idleTimeout of [10, -1]) {
    await t.test(`${idleTimeout} ms`, async () => {
      const box = new Box();
      const { s } = await start(box, { saveRefs: box.saves }, { idleTimeout });
      s.assign(on("th", 4, "t1"));
      await box.expect("open th", "run t1", "pause th", `save th {"snap":"th"} release=true`, "close th");
    });
  }
});

test("an idle timeout of 0 is the default", async () => {
  const box = new Box();
  const { s } = await start(box, { saveRefs: box.saves, next: () => on("th", 4, "t2") }, { idleTimeout: 0 });
  s.assign(on("th", 4, "t1"));
  await until("the first turn to end", () => s.ends.length === 1);
  s.send({ wake: "th" });
  await until("the second turn to end", () => s.ends.length >= 2);
  // It was still there, and nothing was saved in between.
  assert.deepEqual(box.calls.slice(0, 3), ["open th", "run t1", "run t2"]);
});

// That state is too short to set up from outside.
test("a full runner spares threads that have a turn waiting", async (t) => {
  const hold = (phase: Phase, change: { waiting?: boolean } = {}) => ({ phase, waiting: false, ...change });
  for (const [name, max, holds, want] of [
    // The index of the thread that has to go, or -1.
    ["the longest idle", 3, [hold("idle"), hold("idle"), hold("busy")], 0],
    ["one too many", 2, [hold("busy"), hold("idle"), hold("busy")], 1],
    ["all busy", 2, [hold("busy"), hold("busy")], -1],
    ["not full", 4, [hold("idle"), hold("idle"), hold("busy")], -1],
    ["one waiting", 2, [hold("idle", { waiting: true }), hold("idle")], 1],
    ["all waiting", 2, [hold("idle", { waiting: true }), hold("idle", { waiting: true })], -1],
    ["one leaving", 2, [hold("leaving"), hold("idle")], -1],
  ] as const) {
    await t.test(name, () => {
      let told = -1;
      makeRoom(holds.map((h, i) => ({ ...h, owned: { ended: false }, idleSince: i, leave: () => (told = i) })), max);
      assert.equal(told, want);
    });
  }
});

test("a full runner gives back the thread that is idle the longest", async () => {
  const finish = new Gate();
  const box = new Box({
    run: async (_, thread) => {
      // a is idle by the time b is
      if (thread === "b") await box.closed("a");
      if (thread === "c") await finish.passed();
    },
  });
  const { s } = await start(box, {}, { ...warm, maxThreads: 2 });
  const closed = async (...want: string[]) => {
    const got = () => box.calls.filter((c) => c.startsWith("close"));
    await until("an instance to close", () => got().length >= want.length);
    assert.deepEqual(got(), want);
  };
  s.assign(on("a", 1, "a1"));
  await until("a's turn to end", () => s.ends.length === 1);
  s.assign(on("b", 1, "b1")); // a makes room, and b stays warm
  await closed("close a");
  await until("b's turn to end", () => s.ends.length === 2);
  s.assign(on("c", 1, "c1")); // b makes room, and c runs
  await closed("close a", "close b");
  finish.open();
  await until("c's turn to end", () => s.ends.length === 3);
  await closed("close a", "close b"); // one thread of two slots, so c stays
});

// With one slot, a parent that parks makes room for its child, and the child for the parent.
// The parent's next instance waits until its last one is closed.
test("a parent and its child on one slot", async () => {
  const release = new Gate();
  let first = true;
  const box = new Box({
    run: async (turn) => {
      if (turn.id !== "p1") return;
      try {
        await turn.join(["child"]);
      } finally {
        if (first) {
          first = false;
          await release.passed();
        }
      }
    },
  });
  let parked = false;
  const begin = (): Outcome => {
    if (parked) return { decision: "done", result: { value: "[]" } };
    parked = true;
    return { decision: "parked" };
  };
  const { s } = await start(box, { saveRefs: box.saves, begin }, { ...warm, maxThreads: 1 });
  s.assign(on("parent", 1, "p1"));
  await until("the parent to park", () => s.begins.length === 1);
  s.assign(on("child", 1, "c1"));
  const child = [
    "open parent", "run p1", "open child", "run c1", "pause child", `save child {"snap":"child"} release=true`, "close child",
  ];
  await box.expect(...child);

  s.assign(on("parent", 2, "p1"));
  release.open();
  await box.expect(
    ...child, "close parent", "open parent", "run p1", "pause parent", `save parent {"snap":"parent"} release=true`, "close parent",
  );
});

test("shutdown pauses every thread", async (t) => {
  const { pass } = clock(t);
  const ttl = 12_000;
  const running = new Gate();
  let opened: AbortSignal | undefined;
  const box = new Box({
    open: (thread, signal) => {
      if (thread.id === "busy") opened = signal;
    },
    run: async (turn, thread) => {
      if (thread !== "busy") return;
      running.open();
      try {
        await untilStopped(turn.signal);
      } finally {
        box.calls.push("stopped");
      }
    },
    pause: async (signal) => {
      await sleep(ttl * 1.5, signal); // longer than the lease lasts by itself
      return { a: "1" };
    },
  });
  const { s, stop } = await start(box, { saveRefs: box.saves }, warm);
  s.assign(on("idle", 1, "i1", ttl));
  await pass("a thread to be idle", () => s.ends.length === 1);
  s.assign(on("busy", 1, "b1", ttl));
  await running.passed();
  const stopped = new Gate();
  void stop().finally(() => stopped.open());
  await pass("the runner to stop", () => stopped.opened);

  const at = (call: string) => box.calls.indexOf(call);
  assert.equal(at("the signal from open ended early"), -1);
  for (const thread of ["idle", "busy"]) {
    const order = [at(`pause ${thread}`), at(`save ${thread} {"a":"1"} release=true`), at(`close ${thread}`)];
    if (thread === "busy") order.unshift(at("stopped"));
    assert.ok(!order.includes(-1), box.calls.join());
    assert.deepEqual(order, [...order].sort((a, b) => a - b), box.calls.join());
  }
  assert.equal(s.ends.length, 1, "the turn that was stopped was ended");
  assert.ok(opened?.aborted, "the signal from open outlived the instance");
});

// A runner that stops accepts no turn any more. One that it accepted, or may have, goes back to the
// queue, unless runTurn was called for it.
test("a turn that never began is handed back", async (t) => {
  const check = (box: Box, s: Server, want: string, accepted = "t1") => {
    assert.equal(s.saves.length, 1);
    assert.ok(s.saves[0]!.release);
    assert.equal(s.saves[0]!.unstarted, want);
    assert.deepEqual([...new Set(s.accepts.map((a) => a.turn))], accepted ? accepted.split(" ") : []);
    assert.ok(!box.calls.includes(`run ${want || "t2"}`), box.calls.join());
  };
  await t.test("from endTurn", async () => {
    const running = new Gate();
    // It was finished all the same.
    const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal).catch(() => {})) });
    const { s, stop } = await start(box, { end: () => on("th", 1, "t2") }, warm);
    s.assign(on("th", 1, "t1"));
    await running.passed();
    await stop();
    check(box, s, "");
  });
  await t.test("from nextTurn", async () => {
    const answer = new Gate();
    const box = new Box();
    const { s, stop } = await start(box, { next: async () => (await answer.passed(), on("th", 1, "t2")) }, warm);
    s.assign(on("th", 1, "t1"));
    s.send({ wake: "th" });
    await until("nextTurn", () => s.nexts.length === 1);
    const stopped = stop();
    await until("the runner to have left", () => s.left === 1);
    answer.open();
    await stopped;
    check(box, s, "");
  });
  await t.test("the answer to acceptTurn is missing", async () => {
    const box = new Box();
    const { s, stop } = await start(box, { accept: () => Promise.reject(unreachable) }, warm);
    // Its release fails for a while too. Without it, the turn would count.
    s.failNext("saveRefs", new BotcoreError("internal"), new BotcoreError("busy"), unreachable, unreachable);
    s.assign(on("th", 1, "t1", 300));
    await until("some tries", () => s.accepts.length > 2);
    assert.equal(s.saves.length, 0);
    await stop();
    check(box, s, "t1");
    assert.deepEqual(box.calls, []);
  });
  // Waiting for the answer would take the time that there is for the release.
  await t.test("while acceptTurn is open", async () => {
    const [accepting, answer] = [new Gate(), new Gate()];
    const box = new Box();
    const accept = async () => (accepting.open(), await answer.passed(), { assignment: on("th", 1, "t1") });
    const { s, stop } = await start(box, { accept }, warm);
    s.assign(on("th", 1, "t1"));
    await accepting.passed();
    await stop();
    check(box, s, "t1");
    answer.open();
  });
  await t.test("acceptTurn is refused", async () => {
    const box = new Box();
    const { s } = await start(box, { accept: () => Promise.reject(new BotcoreError("denied")) }, warm);
    s.assign(on("th", 1, "t1"));
    await until("the release", () => s.saves.length === 1);
    check(box, s, "t1");
    assert.equal(s.accepts.length, 1);
  });
  await t.test("while opening", async () => {
    const opening = new Gate();
    const box = new Box({ open: (_, signal) => (opening.open(), untilStopped(signal)) });
    const { s, stop } = await start(box, {}, warm);
    s.assign(on("th", 1, "t1"));
    await opening.passed();
    await stop();
    check(box, s, "t1");
  });
  await t.test("not one that began", async () => {
    const running = new Gate();
    const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal)) });
    const { s, stop } = await start(box, {}, warm);
    s.assign(on("th", 1, "t1"));
    await running.passed();
    await stop();
    check(box, s, "");
  });
});

test("one pauseTimeout bounds all pauses at the end", async (t) => {
  const { pass } = clock(t);
  const box = new Box({ pause: (signal) => untilStopped(signal) });
  const { s, stop } = await start(box, {}, { ...warm, pauseTimeout: 10_000 });
  for (const thread of ["a", "b"]) s.assign(on(thread, 1, thread));
  await pass("both to be idle", () => s.ends.length === 2);
  const stopped = new Gate();
  void stop().finally(() => stopped.open());
  const took = await pass("the runner to stop", () => stopped.opened);
  assert.ok(took <= 10_000, `it took ${took} ms, longer than one pauseTimeout for both`);
  // There is time left to give the threads up.
  const given = { refs: {}, release: true, unstarted: "" };
  assert.deepEqual(s.saves, [given, given]);
});

test("a pause that ignores its signal can't hold the thread forever", async (t) => {
  const { pass, wait } = clock(t);
  const [ttl, pauseTimeout] = [30_000, 5_000];
  const hang = new Gate();
  t.after(() => hang.open()); // or a runner that fails here never stops
  const box = new Box({ pause: () => hang.passed() });
  const { s, stop } = await start(box, {}, { pauseTimeout });
  s.assign(on("th", 1, "t1", ttl));
  await pass("the pause", () => box.calls.includes("pause th"));
  await wait(pauseTimeout + ttl);
  const beats = s.calls("heartbeat");
  await wait(10 * ttl);
  assert.equal(s.calls("heartbeat"), beats, "a thread whose pause had to end long ago has heartbeats");
  hang.open();
  await pass("the instance to close", () => box.calls.includes("close th"));
  assert.deepEqual(box.calls, ["open th", "run t1", "pause th", "the signal from open ended early", "close th"]);
  assert.deepEqual(s.saves, []);
  await stop();
});

test("there is no pause without the lease", async (t) => {
  await t.test("lost", async (t) => {
    const { pass } = clock(t);
    const box = new Box();
    const { s, stop } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { lost: true })] }, warm);
    s.assign(on("th", 1, "t1"));
    const took = await pass("the instance to close", () => box.calls.includes("close th"));
    assert.ok(took < longTTL / 2, `it took ${took} ms, so the runner stopped by itself`);
    assert.deepEqual(box.calls, ["open th", "run t1", "close th"]);
    assert.equal(s.saves.length, 0);
    await stop();
  });
  await t.test("lost, says nextTurn", async () => {
    const box = new Box();
    const { s } = await start(box, { next: lost }, warm);
    s.assign(on("th", 1, "t1"));
    s.send({ wake: "th" });
    await box.expect("open th", "run t1", "close th");
    assert.equal(s.saves.length, 0);
  });
  await t.test("parked", async () => {
    const box = new Box({ run: (turn) => turn.ask("k", { text: "" }) as Promise<never> });
    const { s } = await start(box, { begin: () => ({ decision: "parked" }) }, warm);
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t1", "close th");
    assert.equal(s.saves.length, 0);
  });
  await t.test("crashed", async () => {
    const box = new Box();
    const stop = new AbortController();
    const { s } = await start(box, {}, { ...warm, signal: stop.signal });
    s.assign(on("th", 1, "t1"));
    await until("the turn to end", () => s.ends.length === 1);
    stop.abort(crashed);
    await box.expect("open th", "run t1", "close th");
    assert.equal(s.saves.length, 0);
  });
});

test("a failed open gives the thread up", async () => {
  const box = new Box({ open: () => Promise.reject(new Error("no box")) });
  const { s } = await start(box, { saveRefs: box.saves }, warm);
  s.assign(on("th", 1, "t1"));
  await box.expect("open th", "save th {} release=true");
  assert.deepEqual(s.ends, [{ turn: "t1", status: "failed", error: "opening the instance: no box" }]);
});

test("a cancel while opening", async (t) => {
  for (const fails of [true, false]) {
    await t.test(`open ${fails ? "fails" : "succeeds"}`, async () => {
      const opening = new Gate();
      const box = new Box({
        open: async (_, signal) => {
          opening.open();
          await untilStopped(signal).catch((err) => {
            if (fails) throw err;
          });
        },
      });
      const { s } = await start(box, {}, warm);
      s.assign(on("th", 1, "t1"));
      await opening.passed();
      s.cancel("th", "t1");
      await until("the thread to be given up", () => s.saves.length === 1);
      assert.deepEqual(s.ends, [{ turn: "t1", status: "cancelled" }]);
      await box.expect(...(fails ? ["open th"] : ["open th", "close th"]));
    });
  }
});

test("a failed pause still gives the thread up", async (t) => {
  for (const [name, pause] of Object.entries({
    error: () => Promise.reject(new Error("disk full")),
    "a ref that isn't text": () => ({ a: 1 }) as unknown as Record<string, string>,
  })) {
    await t.test(name, async () => {
      const box = new Box({ pause });
      const { s } = await start(box, { saveRefs: box.saves });
      s.assign(on("th", 1, "t1"));
      await box.expect("open th", "run t1", "pause th", "save th {} release=true", "close th");
    });
  }
});

test("botcore refuses the refs", async (t) => {
  await t.test("for a stale lease", async () => {
    const box = new Box();
    const { s } = await start(box, { saveRefs: lost });
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t1", "pause th", "close th");
    assert.equal(s.calls("saveRefs"), 1);
  });
  await t.test("because they are bad", async () => {
    const box = new Box();
    const saveRefs: Hooks["saveRefs"] = (_, save) => {
      if (Object.keys(save.refs).length > 0) throw new BotcoreError("invalid");
    };
    const { s } = await start(box, { saveRefs });
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t1", "pause th", "close th");
    const save = { release: true, unstarted: "" };
    assert.deepEqual(s.saves, [{ ...save, refs: { snap: "th" } }, { ...save, refs: {} }]);
  });
});

// What becomes of an end that botcore can't store yet is in outage.test.ts.
test("botcore refuses the end of a turn", async (t) => {
  for (const code of ["denied", "not_found", "parked"] as const) {
    await t.test(code, async () => {
      const box = new Box();
      const { s } = await start(box, { saveRefs: box.saves, end: () => Promise.reject(new BotcoreError(code)) }, warm);
      s.assign(on("th", 1, "t1"));
      await box.expect("open th", "run t1", "pause th", `save th {"snap":"th"} release=true`, "close th");
      assert.equal(s.ends.length, 1);
      assert.equal(s.saves[0]!.unstarted, "");
    });
  }
  await t.test("every end", async () => {
    const box = new Box();
    const { s } = await start(box, { saveRefs: box.saves, end: () => Promise.reject(new BotcoreError("invalid", "no")) }, warm);
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t1", "pause th", `save th {"snap":"th"} release=true`, "close th");
    assert.deepEqual(s.ends.map((e) => e.status), ["done", "failed"]);
  });
  await t.test("the lease is lost", async () => {
    const box = new Box();
    const { s } = await start(box, { end: lost }, warm);
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t1", "close th");
    assert.equal(s.ends.length, 1);
    assert.equal(s.saves.length, 0);
  });
});

test("an offer for a runtime that the runner doesn't have goes back at once", async () => {
  const box = new Box();
  const { s } = await start(box, {}, warm);
  const a = on("th", 1, "t1");
  a.thread.runtime = "else";
  s.assign(a);
  await until("the thread to go back", () => s.saves.length === 1);
  assert.deepEqual([s.saves, s.accepts, box.calls], [[{ refs: {}, release: true, unstarted: "" }], [], []]);
});

// botcore counts the slots. It knows of a free one before the runner does, for example when a turn
// has parked and the answer is still on its way.
test("a runner takes an offer although it counts itself full", async () => {
  const finish = new Gate();
  const box = new Box({ run: () => finish.passed() });
  const { s } = await start(box, {}, { ...warm, maxThreads: 1 });
  s.assign(on("a", 1, "a1"));
  await until("the first turn to run", () => box.calls.includes("run a1"));
  s.assign(on("b", 1, "b1"));
  await until("the second turn to run", () => box.calls.includes("run b1"));
  assert.equal(s.saves.length, 0);
  finish.open();
  await until("both turns to end", () => s.ends.length === 2);
});

// Its lease is not extended before it is accepted, and nothing here counts on it yet.
test("what is said about accepting a turn", async (t) => {
  for (const [code, want] of [
    ["lease_lost", ["info the offered turn is not this runner's any more"]],
    ["denied", ["error botcore refused to start the turn that it offered, letting go of the thread"]],
  ] as const) {
    await t.test(code, async () => {
      const said: string[] = [];
      const note = (level: string) => (message: string) => void said.push(`${level} ${message}`);
      const logger = { debug() {}, info: note("info"), warn: note("warn"), error: note("error") };
      const answer = new Gate();
      const accept = async () => (await answer.passed(), Promise.reject(new BotcoreError(code)));
      const heartbeat: Hooks["heartbeat"] = (leases) => leases.map((l) => state(l.thread, { notRenewed: true }));
      const box = new Box();
      const { s, stop } = await start(box, { accept, heartbeat }, { ...warm, logger });
      s.assign(on("th", 1, "t1", 1500));
      await until("two heartbeats", () => s.calls("heartbeat") > 1);
      answer.open();
      const about = () => said.filter((m) => /offered|not extended|accepting/.test(m));
      await until("a word about it", () => about().length > 0);
      await stop();
      assert.deepEqual(about(), want);
    });
  }
});

// The notice of a cancel can overtake the answer to acceptTurn.
test("a cancel while accepting", async () => {
  const [accepting, answer] = [new Gate(), new Gate()];
  const box = new Box();
  const accept = async () => (accepting.open(), await answer.passed(), { assignment: on("th", 4, "t1") });
  const { s } = await start(box, { accept });
  s.assign(on("th", 4, "t1"));
  await accepting.passed();
  s.cancel("th", "t1");
  // The runner handles what the stream brings in order, so once it has asked for this one, it knows
  // of the cancel.
  s.send({ deleted: { id: 7n, take: "a", thread: "other", runtime: "agent", scope: [], refs: {} } });
  await until("the deletion", () => s.confirmed.length === 1);
  answer.open();
  await until("the thread to be given up", () => s.saves.length === 1);
  assert.deepEqual(s.ends, [{ turn: "t1", status: "cancelled" }]);
  assert.deepEqual(box.calls, ["deleted other"]); // it wasn't even opened
});

test("a turn that is not to be run any more", async (t) => {
  await t.test("another one waits", async () => {
    const box = new Box();
    const next = on("th", 1, "t2");
    const accept: Hooks["accept"] = ({ turn }) =>
      turn === "t1" ? { offer: { lease: next.lease, turn: "t2", runtime: "agent", ttl: next.ttl } } : { assignment: next };
    const { s } = await start(box, { accept });
    s.assign(on("th", 1, "t1"));
    await box.expect("open th", "run t2", "pause th", "close th");
    assert.deepEqual(s.accepts.map((a) => a.turn), ["t1", "t2"]);
  });
  await t.test("none waits, and there is no instance", async () => {
    const box = new Box();
    const { s } = await start(box, { accept: () => ({}) }, warm);
    s.assign(on("th", 1, "t1"));
    await until("the thread to go back", () => s.saves.length === 1);
    assert.deepEqual([s.saves[0]!.unstarted, box.calls], ["", []]);
  });
  await t.test("none waits, and the instance stays", async () => {
    const box = new Box();
    let turns = 0;
    const accept: Hooks["accept"] = ({ turn }) => (turn === "t2" ? {} : { assignment: on("th", 1, turn) });
    const { s } = await start(box, { accept, next: () => on("th", 1, `t${++turns + 1}`) }, warm);
    s.assign(on("th", 1, "t1"));
    for (const n of [2, 3]) {
      await until("the turn before", () => s.accepts.length === n - 1);
      s.send({ wake: "th" });
    }
    await until("the last turn to end", () => s.ends.length === 2);
    assert.deepEqual(box.calls, ["open th", "run t1", "run t3"]);
  });
});

test("a thread was deleted", async (t) => {
  const refs = { box: { value: "b1", seq: 5 } };
  const notice = (id: bigint, thread: string, runtime = "agent", take = "a") => ({
    deleted: { id, take, thread, runtime, scope: ["acme"], refs },
  });
  await t.test("confirmed", async () => {
    let got: Thread | undefined;
    const box = new Box({ deleted: (thread) => void (got = thread) });
    const { s } = await start(box);
    s.send(notice(7n, "th"));
    await until("the confirmation", () => s.confirmed.length === 1);
    assert.deepEqual(s.confirmed, ["7/a"]);
    assert.deepEqual(got, { id: "th", scope: ["acme"], refs, lastSeq: 0, epoch: 0, leaseTtl: 0 });
  });
  await t.test("held", async () => {
    const box = new Box();
    const { s } = await start(box, {}, warm);
    s.assign(on("th", 1, "t1"));
    await until("the thread to be idle", () => s.ends.length === 1);
    s.send(notice(7n, "th"));
    await box.expect("open th", "run t1", "close th", "deleted th");
    assert.equal(s.saves.length, 0);
  });
  await t.test("failed", async () => {
    const box = new Box({ deleted: () => Promise.reject(new Error("no network")) });
    const { s, stop } = await start(box);
    s.send(notice(7n, "th"));
    await box.expect("deleted th");
    // The runner may still be busy with the first notice, and ignore some.
    await until("the second try", () => (s.send(notice(7n, "th")), box.calls.length >= 2));
    await stop();
    assert.equal(s.confirmed.length, 0);
  });
  await t.test("in progress", async () => {
    const finish = new Gate();
    const box = new Box({ deleted: () => finish.passed() });
    const { s } = await start(box);
    s.send(notice(7n, "th"));
    s.send(notice(7n, "th", "agent", "b"));
    s.send(notice(8n, "other")); // so the repeat has been read by now
    await until("both notices", () => box.calls.includes("deleted other"));
    finish.open();
    await until("both confirmations", () => s.confirmed.length === 2);
    assert.equal(box.calls.length, 2);
    assert.deepEqual(s.confirmed.toSorted(), ["7/b", "8/a"]); // the last notice of each
  });
  await t.test("without a deleted method, and without such a runtime", async () => {
    const { s, stop } = await start(custom("agent", {}, () => {}));
    s.send(notice(6n, "th", "else"));
    s.send(notice(7n, "th"));
    await until("the confirmation", () => s.confirmed.length > 0);
    await stop();
    assert.deepEqual(s.confirmed, ["7/a"]);
  });
});
