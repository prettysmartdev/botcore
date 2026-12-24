import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import type { EarlyText, Event } from "../core/index.js";
import { compactJSON, endFrame, frame, type Problem } from "./format.js";

// The right side is what Go's json.Marshal makes of a json.RawMessage.
test("JSON from botcore keeps everything but white space", () => {
  for (const [json, want] of [
    [` { "a b" : [ 1.50 , -0, 1e2 ,\n\t"x \\" y\\\\" ] , "b":{} }`, `{"a b":[1.50,-0,1e2,"x \\" y\\\\"],"b":{}}`],
    [`"<a> & \u2028\u2029 \\u003C \\/ é"`, `"\\u003ca\\u003e \\u0026 \\u2028\\u2029 \\u003C \\/ é"`],
    [`{"z":1,"a":2,"z":3}`, `{"z":1,"a":2,"z":3}`],
    [` 12 `, `12`],
  ] as const) {
    assert.equal(compactJSON(json), want);
  }
  const long = JSON.stringify("a \\ \" ".repeat(500_000));
  assert.equal(compactJSON(` ${long}\n`), long);
});

const event = (change: Partial<Event>): Event => ({
  thread: "th", seq: 3, turn: "", stepKey: "", type: "x", id: "", data: undefined, json: "", time: new Date(Date.UTC(2026, 11, 24, 6, 53, 31, 40)), ...change,
});

test("every update is one server-sent event", () => {
  assert.equal(
    frame({ type: "event", cursor: "7.12", event: event({ turn: "tu", stepKey: "s <1>", type: "message", id: "m\n1", json: `{"text": "a  b"}` }) }),
    `id: 7.12\nevent: event\ndata: {"thread":"th","seq":3,"turn":"tu","step_key":"s \\u003c1\\u003e","type":"message","id":"m\\n1",` +
      `"data":{"text":"a  b"},"time":"2026-12-24T06:53:31.040Z"}\n\n`,
  );
  assert.equal(
    frame({ type: "event", cursor: "7.13", event: event({ type: "step.retried", json: `{"attempt":2}` }) }),
    `id: 7.13\nevent: void\ndata: {"thread":"th","seq":3,"type":"step.retried","data":{"attempt":2},"time":"2026-12-24T06:53:31.040Z"}\n\n`,
  );
  assert.equal(
    frame({ type: "text", text: { text: "é\u2028\b\f\x01", offset: 0, attempt: 1, stepKey: "", turn: "tu", thread: "th" } }),
    `event: text\ndata: {"thread":"th","turn":"tu","step_key":"","attempt":1,"offset":0,"text":"é\\u2028\\b\\f\\u0001"}\n\n`,
  );
  assert.equal(frame({ type: "checkpoint", cursor: "7.14", live: true }), `id: 7.14\nevent: checkpoint\ndata: {"live":true}\n\n`);
  assert.equal(frame({ type: "reload", cursor: "8.1" }), `id: 8.1\nevent: reload\ndata: {}\n\n`);
  const end = (status: number) => endFrame({ message: "gone", code: "x" }, status);
  assert.equal(end(404), `event: end\ndata: {"code":"x","message":"gone","status":404}\n\n`);
  // What can go away by itself says when to come back.
  assert.equal(end(500), `event: end\ndata: {"code":"x","message":"gone","status":500}\n\n`);
  for (const status of [429, 503]) {
    assert.equal(end(status), `event: end\ndata: {"code":"x","message":"gone","status":${status},"retry_after":1}\n\n`);
  }
});

// Every language's BFF reads this file and has to write the other one.
test("the stream that all languages share", () => {
  const read = (name: string) => readFileSync(new URL(`../../../conformance/testdata/sse/${name}`, import.meta.url), "utf8");
  type Line = Record<string, unknown> & { cursor: string; event?: Record<string, unknown>; text?: Record<string, unknown>; checkpoint?: { live: boolean }; end?: Problem & { status: number } };
  const frames = read("updates.jsonl").trim().split("\n").map((line) => {
    const { cursor, event, text, checkpoint, end } = JSON.parse(line) as Line;
    if (end) return endFrame(end, end.status);
    if (text) return frame({ type: "text", text: { ...text, stepKey: text.step_key } as unknown as EarlyText });
    if (checkpoint) return frame({ type: "checkpoint", cursor, live: checkpoint.live });
    if (!event) return frame({ type: "reload", cursor });
    const { step_key: stepKey = "", data: json = "", time, ...rest } = event;
    return frame({ type: "event", cursor, event: { turn: "", id: "", ...rest, stepKey, json, data: undefined, time: new Date(time as string) } as Event });
  });
  const want = read("stream.txt").split(/(?<=\n\n)/);
  assert.deepEqual(frames, want);
});
