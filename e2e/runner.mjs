// The test runner on the SDK for TypeScript, with one runtime, "typed". It does what the runtime
// "steady" of cmd/agents does, and tells the ledger the same.

import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { custom, run } from "@botcore/sdk/runtime";

const { BOTCORE_URL, BOTCORE_TOKEN, BOTCORE_RUNNER_SLOTS, BOTCORE_RUNNER_GRACE_SECONDS, E2E_LEDGER } = process.env;
const pauseTimeout = 5000;

async function ran(turn, step, once, signal) {
  const body = JSON.stringify({ turn: turn.id, step, once, run: randomUUID() });
  for (;;) {
    try {
      if ((await fetch(`${E2E_LEDGER}/ran`, { method: "POST", body, signal })).ok) return;
    } catch {
      signal.throwIfAborted();
    }
    await sleep(200, undefined, { signal });
  }
}

const step = (turn, key, effect, takes) =>
  turn.step(key, effect, async (step) => {
    await ran(turn, key, effect === "once", step.signal);
    const pieces = 4;
    for (let i = 1; i <= pieces; i++) {
      step.text(`${key} ${i} of ${pieces}. ${"word ".repeat(20)}\n`);
      await sleep(takes / pieces, undefined, { signal: step.signal });
    }
    return { step: key };
  });

const typed = custom("typed", { replay: true }, async (turn) => {
  const { ms } = JSON.parse(turn.input[0].text);
  await step(turn, "think", "pure", ms / 2);
  await step(turn, "pay", "once", ms / 2);
});

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await run({
  url: BOTCORE_URL,
  token: BOTCORE_TOKEN,
  runtimes: [typed],
  signal: stop.signal,
  maxThreads: Number(BOTCORE_RUNNER_SLOTS),
  finishTimeout: Number(BOTCORE_RUNNER_GRACE_SECONDS) * 1000 - pauseTimeout - 5000,
  pauseTimeout,
});
