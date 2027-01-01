import assert from "node:assert/strict";
import { test } from "node:test";

import { BotcoreError, decodeExactJSON, decodeJSON, defaultLogger, encodeJSON, encodePlainJSON, hasCode, quote, readerDelay, TransportError } from "./index.js";

test("an error matches by its code, also through its causes", () => {
  const err = new Error("begin step", { cause: new BotcoreError("busy", "queue full", "retry later") });
  assert.ok(hasCode(err, "busy"));
  assert.ok(!hasCode(err, "denied"));
  assert.ok(hasCode(new AggregateError([new Error("x"), err]), "busy"));
  assert.ok(!hasCode(undefined, "busy"));
  assert.equal((err.cause as Error).message, "queue full (retry later)");
  assert.equal(new BotcoreError("invalid").message, "invalid");
  const loop = new Error("loop");
  loop.cause = loop;
  assert.ok(!hasCode(loop, "busy"));
});

// The right side is what Go's json.Marshal gives for the same value.
test("values are encoded as the Go SDK does", () => {
  for (const [value, want] of [
    [undefined, "null"],
    [null, "null"],
    [{ b: 1, a: [true, "x"], left: undefined }, `{"b":1,"a":[true,"x"]}`],
    ["<a href=\"x\">&\u2028\u2029</a>", String.raw`"\u003ca href=\"x\"\u003e\u0026\u2028\u2029\u003c/a\u003e"`],
    ["\u0000\u0001\b\t\n\f\r\u007f\\é😀", String.raw`"\u0000\u0001\b\t\n\f\r` + "\u007f" + String.raw`\\é😀"`],
    ["\\ud800", String.raw`"\\ud800"`],
    ["a\ud800b", `"a\ufffdb"`],
    [[0.1, 1, 1.5e300, 1e21, 1e20, 1e-6, 1e-7, -0], "[0.1,1,1.5e+300,1e+21,100000000000000000000,0.000001,1e-7,-0]"],
    [[2 ** 53, 9007199254740993n, -(2n ** 63n), 2n ** 64n - 1n], "[9007199254740992,9007199254740993,-9223372036854775808,18446744073709551615]"],
    [{ bytes: new Uint8Array([1, 2, 255]), buffer: Buffer.from("hi") }, `{"bytes":"AQL/","buffer":"aGk="}`],
  ] as const) {
    assert.equal(encodeJSON(value), want);
  }
});

test("plain JSON escapes only what JSON asks for", () => {
  assert.equal(encodePlainJSON(["<&>\u2028", "\\u2028\u0001", "\ud800"]), String.raw`["<&>` + "\u2028" + String.raw`","\\u2028\u0001","` + "\ufffd" + `"]`);
});

test("names are quoted as in Go", () => {
  for (const [s, want] of [
    ["pay", `"pay"`],
    [`a"b\\c`, String.raw`"a\"b\\c"`],
    ["\0\x07\b\t\n\v\f\r\x1b\x7f", String.raw`"\x00\a\b\t\n\v\f\r\x1b\x7f"`],
    ["é😀 <&>", `"é😀 <&>"`],
    ["\u00a0\u200b\ue000\u{e0001}", String.raw`"\u00a0\u200b\ue000\U000e0001"`],
  ] as const) {
    assert.equal(quote(s), want);
  }
});

test("what JSON can't carry is an error", () => {
  const cycle: { self?: unknown } = {};
  cycle.self = cycle;
  for (const value of [NaN, { a: [Infinity] }, () => 1, { a: () => 1 }, [Symbol("x")], new Map(), { a: new Set() }, 2n ** 64n, cycle]) {
    assert.throws(() => encodeJSON(value), (err) => hasCode(err, "invalid"));
  }
});

test("large integers keep their digits", () => {
  for (const [text, want] of [
    ["[9007199254740991,-9007199254740991]", [9007199254740991, -9007199254740991]],
    ["[9007199254740992,9223372036854775807]", [9007199254740992n, 9223372036854775807n]],
    [`{"id":18446744073709551615,"s":"9007199254740993","f":0.12345678901234567}`, { id: 18446744073709551615n, s: "9007199254740993", f: 0.12345678901234567 }],
    // Postgres stores 1e+21 as this.
    ["1000000000000000000000", 1e21],
    [`"a1234567890123456"`, "a1234567890123456"],
  ] as const) {
    assert.deepEqual(decodeJSON(text), want);
  }
  // A rerun can't differ from the first run, whichever way the database wrote it.
  assert.deepEqual(decodeJSON("1e+21"), decodeJSON("1000000000000000000000"));
});

test("JSON that is only passed on keeps its numbers as they were written", () => {
  const text = `{"n":[1.50,1e2,-0,123456789012345678901234567890,0.1234567890123456789,7,0.5],"s":"1.50"}`;
  const value = decodeExactJSON(text);
  assert.equal(encodeJSON(value), text);
  assert.deepEqual([(value as { n: unknown[] }).n[5], (value as { n: unknown[] }).n[6]], [7, 0.5]);
  assert.deepEqual(decodeExactJSON(`{"a":[1,"1.5"]}`), { a: [1, "1.5"] });
});

// The same numbers are in the test of the SDK for Go.
test("readers that lost their connection at the same moment come back spread out", () => {
  for (const [attempt, limit] of [[0, 1_000], [1, 2_000], [2, 4_000], [3, 5_000], [4, 5_000], [1000, 5_000]] as const) {
    for (const random of [0, 0.25, 0.5, 0.75]) assert.equal(readerDelay(attempt, () => random), random * limit);
  }
});

test("the default logger has the stack of an error only if it isn't about botcore", (t) => {
  const out: unknown[][] = [];
  t.mock.method(console, "error", (...args: unknown[]) => void out.push(args));
  const mine = new TypeError("a fault of the agent");
  defaultLogger.warn("it broke", { runner: "r1", error: new TransportError(new Error("refused")) });
  defaultLogger.warn("it broke", { error: new BotcoreError("denied", "no") });
  defaultLogger.warn("it broke", { error: mine });
  defaultLogger.info("hello");
  assert.deepEqual(out.map((line) => line[1]), [{ runner: "r1", error: "can't reach botcore: refused" }, { error: "no" }, { error: mine }, ""]);
});
