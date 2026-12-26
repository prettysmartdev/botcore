import assert from "node:assert/strict";
import { after, test } from "node:test";

import { context, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";

import { Client } from "../client/index.js";
import { badProviders, hostile, Server } from "../wiretest/index.js";
import { Bff } from "./index.js";

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

const closing: (() => unknown)[] = [];
after(() => Promise.all(closing.map((close) => close())));

const theirs = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01";
const own = { traceId: "1102030405060708090a0b0c0d0e0f10", spanId: "1102030405060708", traceFlags: 1 };
const middleware = `00-${own.traceId}-${own.spanId}-01`;

// The same table is in the test of the BFF for Go. Whoever has a login can send any header, so by
// default none begins a trace.
for (const [name, trust, traceparent, active, want] of [
  ["by default", false, theirs, false, ""],
  ["trusted", true, theirs, false, theirs],
  ["trusted and wrong", true, "00-1", false, ""],
  ["middleware", false, theirs, true, middleware],
  ["middleware goes before trust", true, theirs, true, middleware],
  ["trusted, and there is nothing", true, "", false, ""],
] as const) {
  test(`the traceparent of a browser: ${name}`, async () => {
    const s = await Server.start();
    const client = new Client({ url: s.url, token: "secret" });
    closing.push(() => client.close(), () => s.close());
    const bff = new Bff({ client, login: () => ({ scope: ["acme"], verbs: ["write"] }), trustTraceparent: trust });
    const headers = { "Content-Type": "application/json", tracestate: "a=1", ...(traceparent && { traceparent }) };
    const handle = () => bff.handle(new Request("http://app/turns/u/cancel", { method: "POST", headers, body: "{}" }));
    const { status } = await (active ? context.with(trace.setSpanContext(context.active(), own), handle) : handle());
    assert.equal(status, 200);
    assert.deepEqual(s.parents("Cancel"), [want]);
    assert.ok(s.headers.every((h) => h.tracestate === undefined));
  });
}

test("a request with a context manager or a provider that throws", async (t) => {
  const bad = () => {
    throw new Error("bad provider");
  };
  const fine = new AsyncLocalStorageContextManager().enable();
  const cancel = async (trustTraceparent: boolean, config: object) => {
    const s = await Server.start();
    const client = new Client({ url: s.url, token: "secret", ...config });
    closing.push(() => client.close(), () => s.close());
    const bff = new Bff({ client, login: () => ({ scope: ["acme"], verbs: ["write"] }), trustTraceparent });
    const headers = { "Content-Type": "application/json", traceparent: theirs };
    const { status } = await bff.handle(new Request("http://app/turns/u/cancel", { method: "POST", headers, body: "{}" }));
    assert.equal(status, 200);
    assert.equal(s.parents("Cancel").length, 1);
  };
  // A context is the program's too, and so is the span in it.
  const odd = trace.setSpan(context.active(), { spanContext: bad } as never);
  for (const [name, change] of [["with", { with: bad }], ["active", { active: bad }], ["the span", { active: () => odd }]] as const) {
    for (const trust of [false, true]) {
      await t.test(`${name}, ${trust ? "trusted" : "by default"}`, async () => {
        context.disable();
        context.setGlobalContextManager({
          active: () => fine.active(), with: fine.with.bind(fine), bind: fine.bind.bind(fine), enable: () => fine, disable: () => fine, ...change,
        } as never);
        try {
          await cancel(trust, {});
        } finally {
          context.disable();
          context.setGlobalContextManager(fine.enable());
        }
      });
    }
  }
  for (const at of hostile) await t.test(at, () => cancel(true, badProviders(at)));
});
