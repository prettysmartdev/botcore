// The helper for tests of programs, with the real binary.

import assert from "node:assert/strict";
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
