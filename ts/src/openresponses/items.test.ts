import assert from "node:assert/strict";
import { test } from "node:test";

import type { Event } from "../core/index.js";
import { normal } from "../openresponsestest/index.js";
import { Conversation, eventType, noResult, parseItem } from "./items.js";

const event = (turn: string, type: string, data: string) => ({ turn, type, data: JSON.parse(data) as unknown });

/** Rebuilds the conversation from a log, for the turn "now". */
async function historyOf(events: { turn: string; type: string; data: unknown }[]): Promise<Conversation> {
  const c = new Conversation();
  await c.read({
    id: "now",
    async *history(after = 0) {
      for (const [i, e] of events.entries()) {
        if (i >= after) yield { ...e, json: JSON.stringify(e.data), seq: i + 1, thread: "", stepKey: "", id: "", time: new Date(0) } satisfies Event;
      }
    },
  });
  return c;
}

test("the conversation is rebuilt from the log", async () => {
  const call = `{"items":[{"type":"function_call","call_id":"call_0","name":"f","arguments":"{}"}]}`;
  const out = `{"items":[{"type":"function_call_output","call_id":"call_0","output":"1"}]}`;
  const c = await historyOf([
    event("A", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"hi"}]}`),
    event("A", eventType.items, call),
    event("A", "turn.started", `{"attempt":2,"input":[{"role":"user","text":"hi"}]}`),
    event("Q", "turn.ended", `{"status":"cancelled"}`), // cancelled while it was queued
    event("A", eventType.items, out),
    event("A", eventType.items, call), // the provider uses the same id again
    event("A", "turn.ended", `{"status":"failed"}`),
    event("B", "turn.started", `{"attempt":1,"input":[{"role":"child","text":"{}"}]}`),
    event("B", "turn.steered", `{"key":"steer/0","input":[{"role":"user","text":"also"}]}`),
    event("B", "message", `{"text":"for readers only"}`),
    event("B", eventType.items, `{"items":[{"type":"acme:thing","id":7,"content":{"deep":[1.50]}}]}`),
    event("now", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"now"}]}`),
    event("now", eventType.items, call),
  ]);
  const user = (s: string) => `{"content":[{"text":"${s}","type":"input_text"}],"role":"user","type":"message"}`;
  assert.deepEqual(c.items.map(normal), [
    user("hi"),
    `{"arguments":"{}","call_id":"call_0","name":"f","type":"function_call"}`,
    `{"call_id":"call_0","output":"1","type":"function_call_output"}`,
    `{"arguments":"{}","call_id":"call_0","name":"f","type":"function_call"}`,
    `{"call_id":"call_0","output":"${noResult}","type":"function_call_output"}`,
    user("{}"),
    user("also"),
    `{"content":{"deep":[1.5]},"id":7,"type":"acme:thing"}`,
  ]);
});

test("a log that can't be read is refused", async () => {
  for (const e of [
    event("A", "turn.started", `{"attempt":1}`),
    event("A", eventType.items, `{"items":"x"}`),
    event("A", eventType.items, `{"items":[1]}`),
  ]) {
    await assert.rejects(historyOf([e]), /^Error: openresponses: reading event 1 /);
  }
});

test("reading an item", () => {
  const read = (json: string) => parseItem(JSON.parse(json));
  const { type, text, refusal } = read(`{"role":"assistant","content":[{"type":"text","text":"a"},{"type":"output_text","text":"b"},{"type":"refusal","refusal":"c"},{"type":"x","text":"d"}]}`);
  assert.deepEqual([type, text, refusal], ["message", "ab", "c"]);
  assert.equal(read(`{"type":"message","content":"plain"}`).text, "plain");
  assert.equal(read(`{"type":"message","content":[1]}`).text, "");
  assert.equal(read(`{"type":"reasoning","summary":[{"text":"a"},{"text":""},{"text":"b"}]}`).summary, "a\n\nb");
  // An item that isn't known can use the names for something else.
  assert.deepEqual(read(`{"type":"x","id":1,"name":2,"summary":3}`).id, "");
  for (const json of [`1`, `[]`, `{"type":1}`, `{"type":"message","id":1}`, `{"type":"reasoning","summary":"s"}`, `{"type":"function_call","call_id":"c"}`]) {
    assert.throws(() => read(json), /^Error: openresponses: /, json);
  }
});
