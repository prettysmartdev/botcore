// The runner in docs/runners.md is the program that this test runs.

import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { after, test } from "node:test";

import { bin, inRepository, required, text, World } from "./harness.js";

const world = new World("sqlite");
after(() => world.stop());

test("docs/runners.md has ts/src/e2e/minimal.ts", () => {
  const program = readFileSync(inRepository("ts/src/e2e/minimal.ts"), "utf8");
  assert.ok(readFileSync(inRepository("docs/runners.md"), "utf8").includes("```ts\n" + program + "```\n"));
});

test("it answers", { skip: !existsSync(bin) && !required && `${bin} is not there` }, async () => {
  await world.start();
  const runner = world.script("minimal.js", { BOTCORE_URL: world.url, BOTCORE_TOKEN: world.token });
  const thread = await world.thread("echo");
  assert.equal((await world.end(thread, await world.submit(thread, "hello"))).status, "done");
  const reply = (await world.events(thread)).filter((e) => e.type === "step.text").map((e) => JSON.parse(text(e.data)).text);
  assert.deepEqual(reply, ["You said: hello"]);
  assert.equal(await world.kill(runner, "SIGTERM"), 0, "it stops when it is asked to");
});
