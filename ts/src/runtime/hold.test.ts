import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError } from "../core/index.js";
import { crashed, sleep } from "../wire/index.js";
import type { Assignment, Outcome } from "../wire/index.js";
import { state, until } from "../wiretest/index.js";
import type { Hooks, Server } from "../wiretest/index.js";
import { Box, Gate, on, start, untilStopped, warm } from "./harness.test.js";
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
  assert.deepEqual(s.nexts, ["t1", "t1", "t1", "t2"].map((last) => ({ last, runtime })));

  await stop();
  await box.expect("open th", "run t1", "run t2", "pause th", `save th {"snap":"th"} release=true`, "close th");
});

test("a wake by heartbeat", async () => {
  const box = new Box();
  const { s } = await start(box, {
    heartbeat: ([l]) => [state(l!.thread, { waiting: true })],
    next: () => on("th", 4, "t2"),
  }, warm);
  s.assign(on("th", 4, "t1", 600));
  await until("the second turn to end", () => s.ends.length >= 2);
  assert.deepEqual(box.calls.slice(0, 3), ["open th", "run t1", "run t2"]);
});

// A turn that botcore started here, and whose assignment never arrived, is found through the
// heartbeat: nobody else would ever run it.
test("a turn that never arrived", async (t) => {
  const ttl = 600;
  await t.test("a late duplicate started it", async () => {
    const box = new Box();
    let running = "t1"; // which has been run, so it's no reason to ask
    const { s } = await start(box, {
      heartbeat: ([l]) => [state(l!.thread, { running })],
      next: () => on("th", 4, "t2", ttl),
    }, warm);
    s.assign(on("th", 4, "t1", ttl));
    await until("some heartbeats", () => s.calls("heartbeat") >= 3);
    assert.equal(s.nexts.length, 0);
    running = "t2";
    await until("the turn to end", () => s.ends.length === 2);
    await box.expect("open th", "run t1", "run t2");
    assert.equal(s.nexts[0]?.last, "t1");
  });
  // If the runner gives the thread up before it got the turn, it hands it back.
  for (const [name, hooks] of Object.entries<Hooks>({
    "endTurn failed": { end: internal },
    "nextTurn failed and the runner stops": { next: internal },
  })) {
    await t.test(name, async () => {
      const box = new Box();
      const { s, stop } = await start(box, { ...hooks, heartbeat: ([l]) => [state(l!.thread, { running: "t2" })] }, warm);
      s.assign(on("th", 4, "t1")); // no heartbeat is due during the test
      if (hooks.next) {
        s.send({ wake: "th" });
        await until("nextTurn", () => s.nexts.length > 0);
        await stop();
      }
      await box.expect("open th", "run t1", "pause th", "close th");
      assert.deepEqual(s.saves, [{ refs: { snap: "th" }, release: true, unstarted: "t2" }]);
    });
  }
});

// A thread that comes back to the runner while its last instance still closes waits for that.
test("a thread that is claimed again waits for its old instance", async () => {
  const [replaced, release] = [new Gate(), new Gate()];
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
  await sleep(100, new AbortController().signal); // for an open that doesn't wait
  await box.expect("open th", "run t1");
  release.open();
  await until("the second turn to end", () => s.ends.length === 1);
  await box.expect("open th", "run t1", "close th", "open th", "run t2");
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
  const hold = (phase: Phase, change: { waiting?: boolean; unsure?: boolean } = {}) => ({ phase, waiting: false, unsure: false, ...change });
  for (const [name, max, holds, want] of [
    ["the longest idle", 3, [hold("idle"), hold("idle"), hold("busy")], 0],
    ["not full", 4, [hold("idle"), hold("idle"), hold("busy")], -1],
    ["one waiting", 2, [hold("idle", { waiting: true }), hold("idle")], 1],
    ["one unsure", 2, [hold("idle", { unsure: true }), hold("idle")], 1],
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

test("shutdown pauses every thread", async () => {
  const ttl = 900;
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
  await until("a thread to be idle", () => s.ends.length === 1);
  s.assign(on("busy", 1, "b1", ttl));
  await running.passed();
  await stop();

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

// A turn that the runner is given while it stops goes back to the queue, unless runTurn was
// called for it.
test("a turn that never began is handed back", async (t) => {
  const check = (box: Box, s: Server, want: string) => {
    assert.equal(s.saves.length, 1);
    assert.ok(s.saves[0]!.release);
    assert.equal(s.saves[0]!.unstarted, want);
    assert.ok(!box.calls.includes(`run ${want}`), box.calls.join());
  };
  await t.test("from endTurn", async () => {
    const running = new Gate();
    // It was finished all the same.
    const box = new Box({ run: (turn) => (running.open(), untilStopped(turn.signal).catch(() => {})) });
    const { s, stop } = await start(box, { end: () => on("th", 1, "t2") }, warm);
    s.assign(on("th", 1, "t1"));
    await running.passed();
    await stop();
    check(box, s, "t2");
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
    check(box, s, "t2");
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

test("one pauseTimeout bounds all pauses at the end", async () => {
  const box = new Box({ pause: (signal) => untilStopped(signal) });
  const { s, stop } = await start(box, {}, { ...warm, pauseTimeout: 1000 });
  for (const thread of ["a", "b"]) s.assign(on(thread, 1, thread));
  await until("both to be idle", () => s.ends.length === 2);
  const begun = performance.now();
  await stop();
  assert.ok(performance.now() - begun < 1900, "it took longer than one pauseTimeout for both");
  // There is time left to give the threads up.
  const given = { refs: {}, release: true, unstarted: "" };
  assert.deepEqual(s.saves, [given, given]);
});

test("a pause that ignores its signal can't hold the thread forever", async () => {
  const hang = new Gate();
  const box = new Box({ pause: () => hang.passed() });
  const { s } = await start(box, {}, { pauseTimeout: 50 });
  s.assign(on("th", 1, "t1", 300));
  await box.expect("open th", "run t1", "pause th");
  let n = -1;
  while (n !== s.calls("heartbeat")) {
    n = s.calls("heartbeat");
    await sleep(400, new AbortController().signal);
  }
  hang.open();
  await box.expect("open th", "run t1", "pause th", "the signal from open ended early", "close th");
  assert.deepEqual(s.saves, []);
});

test("there is no pause without the lease", async (t) => {
  await t.test("lost", async () => {
    const box = new Box();
    const { s } = await start(box, { heartbeat: ([l]) => [state(l!.thread, { lost: true })] }, warm);
    s.assign(on("th", 1, "t1", 600));
    await box.expect("open th", "run t1", "close th");
    assert.equal(s.saves.length, 0);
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

test("a failed endTurn gives the thread up", async () => {
  const box = new Box();
  const { s } = await start(box, { saveRefs: box.saves, end: internal }, warm);
  s.assign(on("th", 1, "t1"));
  await box.expect("open th", "run t1", "pause th", `save th {"snap":"th"} release=true`, "close th");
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
    assert.deepEqual(got, { id: "th", scope: ["acme"], refs, lastSeq: 0, epoch: 0 });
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
