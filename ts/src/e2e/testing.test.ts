// The helper for tests of programs, with the real binary.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { test } from "node:test";

import { Client } from "@botcore/sdk/client";
import { custom, run } from "@botcore/sdk/runtime";
import { startBotcore } from "@botcore/sdk/testing";

import { bin, required } from "./harness.js";

test("startBotcore runs a runner and a client", { skip: !existsSync(bin) && !required && `${bin} is not there` }, async () => {
  const botcore = await startBotcore({ binary: bin });
  const stop = new AbortController();
  const echo = custom("echo", { replay: true }, async (turn) => {
    await turn.step("reply", "pure", (step) => step.text(`You said: ${turn.input[0]?.text}`));
  });
  const running = run({ url: botcore.url, token: botcore.token, runtimes: [echo], signal: stop.signal });
  try {
    const client = new Client({ url: botcore.url, token: botcore.token });
    const thread = await client.create({ scope: ["acme"], runtime: "echo" });
    const { turn } = await client.submit(thread, { text: "hello" });
    let said = "";
    for await (const update of client.subscribe({ thread }, { start: "beginning" })) {
      if (update.type !== "event" || update.event.turn !== turn) continue;
      if (update.event.type === "step.text") said += JSON.stringify(update.event.data);
      if (update.event.type === "turn.ended") break;
    }
    assert.match(said, /You said: hello/);
  } finally {
    stop.abort();
    await running;
    await botcore.stop();
  }
});

test("with a short lease the turn of a killed runner soon goes on", { skip: !existsSync(bin) && !required && `${bin} is not there` }, async () => {
  const botcore = await startBotcore({ binary: bin, env: { BOTCORE_LEASE_TTL: "4s" } });
  const { url, token } = botcore;
  const program = `
    import { custom, run } from "@botcore/sdk/runtime";
    const stuck = custom("agent", { replay: true }, async () => { console.log("began"); await new Promise(() => {}); });
    await run({ url: process.env.URL, token: process.env.TOKEN, runtimes: [stuck] });`;
  const killed = spawn(process.execPath, ["--input-type=module", "-e", program], {
    cwd: import.meta.dirname, env: { ...process.env, URL: url, TOKEN: token }, stdio: ["ignore", "pipe", "inherit"],
  });
  const stop = new AbortController();
  let running: Promise<void> | undefined;
  try {
    const client = new Client({ url, token });
    const thread = await client.create({ scope: ["acme"], runtime: "agent" });
    const { turn } = await client.submit(thread, { text: "hello" });
    await once(killed.stdout, "data", { signal: AbortSignal.timeout(20_000) });
    killed.kill("SIGKILL");
    const start = performance.now();
    running = run({ url, token, runtimes: [custom("agent", { replay: true }, async () => {})], signal: stop.signal });
    for await (const update of client.subscribe({ thread }, { start: "beginning" })) {
      if (update.type === "event" && update.event.turn === turn && update.event.type === "turn.ended") break;
    }
    const took = performance.now() - start;
    assert.ok(took < 19_000, `it took ${took} ms, as with the default lease`); // which is over after 20 seconds at the earliest
  } finally {
    killed.kill("SIGKILL");
    stop.abort();
    await running;
    await botcore.stop();
  }
});
