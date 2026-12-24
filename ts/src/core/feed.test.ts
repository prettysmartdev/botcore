import assert from "node:assert/strict";
import { test } from "node:test";

import { formatGrant, Texts } from "./index.js";
import type { Grant, Update } from "./index.js";

const at = { thread: "th", turn: "u", stepKey: "k" };
const early = (attempt: number, offset: number, text: string): Update => ({ type: "text", text: { ...at, attempt, offset, text } });
const event = (type: string, data: unknown): Update =>
  ({ type: "event", cursor: "1.1", event: { ...at, seq: 1, type, id: "", data, json: "", time: new Date(0) } });
const stored = (attempt: number, offset: number, text: string) => event("step.text", { attempt, offset, text });

// The Go SDK's test has the same updates.
test("early and stored text are put together", () => {
  const texts = new Texts();
  for (const [update, want] of [
    [early(1, 2, "l"), undefined], // the beginning is missing
    [early(1, 0, "Hel"), "Hel"],
    [early(1, 3, "lo"), "Hello"],
    [early(1, 3, "lo"), undefined],
    [early(1, 7, "wor"), undefined], // a piece is missing
    [stored(1, 0, "Hello, w"), "Hello, w"],
    [early(1, 7, "world"), "Hello, world"],
    [stored(1, 8, "orld"), undefined],
    [early(2, 0, "By"), "By"], // the step runs again
    [early(1, 12, "!"), undefined],
    [event("step.retried", { attempt: 2 }), undefined],
    [early(2, 2, "e"), "Bye"],
    [stored(3, 0, "So"), "So"],
  ] as const) {
    assert.equal(texts.add(update)?.text, want, JSON.stringify(update));
  }
  assert.deepEqual(texts.add(event("step.retried", { attempt: 4 })), { ...at, attempt: 4, offset: 0, text: "" });
  for (const end of [event("turn.ended", {}), { type: "reload", cursor: "2.1" } as const]) {
    texts.add(stored(4, 0, "x"));
    texts.add(end);
    // It knows nothing of the step any more, so this is as if joined in the middle.
    assert.deepEqual(texts.add(stored(4, 5, "y")), { ...at, attempt: 4, offset: 5, text: "y" });
  }
});

test("offsets of text are in bytes", () => {
  const texts = new Texts();
  const whole = "a\ufeffé漢🌍z";
  assert.equal(texts.add(early(1, 0, "a\ufeffé"))?.text, "a\ufeffé");
  assert.equal(texts.add(stored(1, 1, "\ufeffé漢"))?.text, "a\ufeffé漢"); // a mark that a decoder likes to drop
  assert.equal(texts.add(stored(1, 0, whole))?.text, whole);
  assert.equal(texts.add(early(1, Buffer.byteLength(whole), "!"))?.text, `${whole}!`);
});

test("the end of a turn leaves other turns and threads alone", () => {
  const texts = new Texts();
  const of = (thread: string, turn: string) => ({ ...at, thread, turn, attempt: 1, offset: 0, text: "x" });
  for (const [th, u] of [["a", "1"], ["a", "2"], ["b", "1"]] as const) texts.addEarly(of(th, u));
  texts.addEvent({ thread: "a", turn: "1", seq: 9, stepKey: "", type: "turn.ended", id: "", data: undefined, time: new Date(0) });
  assert.ok(texts.addEarly(of("a", "1")));
  assert.ok(!texts.addEarly(of("a", "2")));
  assert.ok(!texts.addEarly(of("b", "1")));
});

// botcore's own tests read the same strings.
test("grants are written as the header has them", () => {
  for (const [want, scope, verbs] of [
    ["read,write;acme/eng", ["acme", "eng"], ["read", "write"]],
    ["decide;a%20b/%C3%BC/x%3By%2Cz", ["a b", "ü", "x;y,z"], ["decide"]],
    ["read;50%25%2F", ["50%/"], ["read"]],
    [";", [], []], // which botcore refuses
    ["read%3Bother%0A;acme", ["acme"], ["read;other\n"]], // and this
  ] as [string, string[], Grant["verbs"]][]) {
    assert.equal(formatGrant({ scope, verbs }), want);
  }
  for (const wrong of [{}, { scope: "acme", verbs: ["read"] }, { scope: ["a\ud800"], verbs: ["read"] }, { scope: [undefined], verbs: ["read"] }]) {
    assert.throws(() => formatGrant(wrong as unknown as Grant), { code: "invalid" });
  }
});
