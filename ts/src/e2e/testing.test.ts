// The helper for tests of programs, with the real binary.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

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

test("botcore stops when the test process is killed", { skip: !existsSync(bin) && !required && `${bin} is not there` }, async () => {
  const dir = mkdtempSync(join(tmpdir(), "botcore-killed-"));
  after(() => rmSync(dir, { recursive: true, force: true }));
  const program = `
    const { startBotcore } = await import(${JSON.stringify(import.meta.resolve("@botcore/sdk/testing"))});
    const botcore = await startBotcore({ binary: ${JSON.stringify(bin)} });
    console.log(botcore.url + ";");
    setInterval(() => {}, 1000);`;
  const parent = spawn(process.execPath, ["--input-type=module", "-e", program], { stdio: ["ignore", "pipe", "inherit"], env: { ...process.env, TMPDIR: dir } });
  const ended = new Promise((resolve) => parent.once("exit", resolve));
  let out = "";
  for await (const part of parent.stdout) if ((out += part).includes(";")) break;
  const url = out.slice(0, out.indexOf(";"));
  await fetch(url);
  parent.kill("SIGKILL");
  await ended;
  const serves = () => fetch(url).then(() => true, () => false);
  for (const deadline = performance.now() + 20_000; await serves(); await sleep(50)) {
    assert.ok(performance.now() < deadline, "botcore is left");
  }
});
