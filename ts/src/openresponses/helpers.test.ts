// What the tests of the package share.

import assert from "node:assert/strict";
import type { TestContext } from "node:test";

import { Endpoint, normal } from "../openresponsestest/index.js";
import type { Script } from "../openresponsestest/index.js";
import type { Runtime } from "../runtime/index.js";
import * as runtimetest from "../runtimetest/index.js";
import { openResponses } from "./index.js";
import type { Config, Tool } from "./index.js";

export const echo: Tool = { name: "echo", effect: "pure", run: ({ args }) => `echo ${JSON.stringify(args)}` };

/** Starts a scripted endpoint and builds a runtime for it. */
export async function serve(t: TestContext, script: Script, config: Partial<Config> = {}): Promise<{ endpoint: Endpoint; agent: Runtime }> {
  const endpoint = await Endpoint.start(script);
  t.after(() => endpoint.close());
  return { endpoint, agent: openResponses({ name: "agent", baseUrl: endpoint.url, model: "scripted", ...config }) };
}

export async function start(t: TestContext, agent: Runtime, config?: runtimetest.TestConfig): Promise<runtimetest.TestThread> {
  const th = await runtimetest.start(agent, config);
  t.after(() => th.close());
  return th;
}

/** Runs one turn and checks how it ends. */
export async function run(th: runtimetest.TestThread, text: string, status: runtimetest.End["status"]) {
  const turn = th.submit(text);
  const end = await th.wait(turn);
  assert.equal(end.status, status, `the turn "${text}": ${end.error}`);
  return { ...end, turn };
}

/** Returns the data of a thread's events of one type. */
export function ofType(th: runtimetest.TestThread, type: string): string[] {
  return th.events().filter((e) => e.type === type).map((e) => normal(e.data));
}

/** Returns the events the runtime wrote, without the steps they came from. */
export function own(th: runtimetest.TestThread): string[] {
  return th
    .events()
    .filter((e) => !/^(turn|step)\./.test(e.type))
    .map((e) => `${e.turn} ${e.type} ${e.id} ${normal(e.data)}`);
}

export const noProblems = (endpoint: Endpoint) => assert.deepEqual(endpoint.problems, []);
