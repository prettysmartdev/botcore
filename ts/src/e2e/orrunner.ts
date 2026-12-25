// The Open Responses runner that openresponses.test.ts starts and kills: an agent with one tool of
// each effect. It does what the Go one, example/cmd/orrunner, does, and is told what to do by the
// same variables:
//
//   BOTCORE_URL, BOTCORE_TOKEN  the botcore instance
//   ORRUNNER_NAME               the runtime's name
//   ORRUNNER_VERSION            the runtime's version, or empty
//   ORRUNNER_MODEL_URL          the model endpoint, which also counts tool runs
//   ORRUNNER_SERVICES_URL       the payment service
//   ORRUNNER_GATE_URL           called by the tool "read", if it is set
//   ORRUNNER_NO_LOOKUP          if set, "pay" can't look up a lost outcome

import { openResponses } from "@botcore/sdk/openresponses";
import type { Tool } from "@botcore/sdk/openresponses";
import { run } from "@botcore/sdk/runtime";

import { report } from "../openresponsestest/index.js";

import "./orphan.js";

const env = (name: string) => process.env[name] ?? "";
const model = env("ORRUNNER_MODEL_URL");

async function call(url: string, init: RequestInit): Promise<Response> {
  const res = await fetch(url, init);
  if (!res.ok) throw new Error(`${url}: ${res.status} ${await res.text()}`);
  return res;
}

const pay: Tool<{ order: string }> = {
  name: "pay",
  effect: "once",
  approval: true,
  async run({ args: { order }, signal }) {
    const body = JSON.stringify({ order, amount: 42 });
    await (await call(`${env("ORRUNNER_SERVICES_URL")}/charge`, { method: "POST", body, signal })).json();
    return `charged ${order}`;
  },
};
if (!env("ORRUNNER_NO_LOOKUP")) {
  // The payment service has no idempotency keys, but it knows its orders.
  pay.unknown = async ({ args: { order }, signal }) => {
    const res = await call(`${env("ORRUNNER_SERVICES_URL")}/charges?order=${encodeURIComponent(order)}`, { signal });
    const { count } = (await res.json()) as { count: number };
    return `${count > 0 ? "charged" : "not charged"} ${order}`;
  };
}

const read: Tool = {
  name: "read",
  effect: "idempotent",
  async run({ tool, idempotencyKey, signal }) {
    if (env("ORRUNNER_GATE_URL")) await (await call(env("ORRUNNER_GATE_URL"), { signal })).text();
    await report(model, tool, idempotencyKey, signal);
    return "a page";
  },
};

const add: Tool<{ a?: number; b?: number }> = {
  name: "add",
  effect: "pure",
  async run({ args: { a = 0, b = 0 }, tool, idempotencyKey, signal }) {
    await report(model, tool, idempotencyKey, signal);
    return a + b;
  },
};

const agent = openResponses({
  name: env("ORRUNNER_NAME"), version: env("ORRUNNER_VERSION"), baseUrl: model, model: "scripted", tools: [pay, read, add],
});

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await run({ url: env("BOTCORE_URL"), token: env("BOTCORE_TOKEN"), runtimes: [agent], signal: stop.signal });
