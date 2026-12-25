import assert from "node:assert/strict";
import { test } from "node:test";

import { decodeExactJSON, encodeJSON } from "../core/index.js";
import type { Event } from "../core/index.js";
import { transcript } from "./index.js";
import { renderInput } from "./input.js";
import { cleanJSON, cleanJSONText, firstBytes, lastBytes, members } from "./json.js";
import { buildTranscript, closeTag, droppedNote, seedPreface } from "./transcript.js";

const ev = (turn: string, stepKey: string, type: string, json: string): Event => ({
  thread: "th", seq: 0, turn, stepKey, type, id: "", data: JSON.parse(json), json, time: new Date(0),
});

const events = [
  ev("1", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"hello"}]}`),
  ev("1", "acp/session", "acp.session", `{"path":"new"}`),
  ev("1", "acp/1", "thinking", `{"text":"secret"}`),
  ev("1", "acp/2", "step.text", `{"offset":0,"text":"hi "}`),
  ev("1", "acp/2", "step.text", `{"offset":3,"text":"there"}`),
  ev("1", "acp/2", "message", `{"text":"hi there"}`),
  ev("1", "acp/3", "tool_call", `{"id":"a","title":"ls","status":"in_progress","input":{"n": 1.50, "cmd": "ls \\u003c&\\u2028"}}`),
  ev("1", "acp/4", "tool_call", `{"id":"a","status":"completed","output":"raw","content":[{"type":"content","content":{"type":"text","text":"file.txt"}},{"type":"diff","path":"/x"}]}`),
  ev("1", "acp/ask/1", "answer", `{"key":"acp/ask/1","answer":{"option":"yes"}}`),
  ev("1", "", "turn.ended", `{"status":"done"}`),
  ev("2", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"more"}]}`),
  ev("2", "acp/1", "step.text", `{"offset":0,"text":"half"}`),
  ev("2", "acp/2", "tool_call", `{"id":"b","name":"cat","output":"${"é".repeat(600)}"}`),
  ev("2", "", "turn.ended", `{"status":"failed","error":"lost"}`),
  ev("3", "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"now"}]}`),
];

test("a transcript has what was said and done", async () => {
  assert.equal(
    await buildTranscript(events, "3", 10_000),
    `[User]
hello

[You]
hi there

[Tool] ls (completed)
input: {"cmd":"ls <&\u2028","n":1.50}
output: file.txt
changed /x

[Permission]
The answer to your request was: yes

[User]
more

[You]
half
(cut off here)

[Tool] cat (status unknown)
output: ${"é".repeat(500)}...

[Note]
Your work was cut off here and was not finished: lost`,
  );
  assert.equal(await buildTranscript(events.slice(-1), "3", 10_000), "");
});

// A turn that was handed back starts again with the same input, and turns that are cancelled in
// the queue end while another one runs.
test("a transcript has each turn in one piece", async () => {
  const start = `{"attempt":1,"input":[{"role":"user","text":"hello"}]}`;
  const interleaved = [
    ev("1", "", "turn.started", start),
    ev("1", "", "turn.requeued", `{"attempt":1}`),
    ev("1", "", "turn.started", start),
    ev("1", "acp/1", "step.text", `{"offset":0,"text":"hi "}`),
    ev("2", "", "turn.ended", `{"status":"cancelled","error":"cancelled"}`),
    ev("1", "acp/1", "message", `{"text":"hi there"}`),
    ev("1", "", "turn.ended", `{"status":"done"}`),
    ev("3", "", "turn.ended", `{"status":"cancelled","error":"cancelled"}`),
  ];
  assert.equal(await transcript(interleaved, 10_000), "[User]\nhello\n\n[You]\nhi there");
});

test("a transcript keeps the newest part", async () => {
  const many = Array.from({ length: 500 }, (_, i) => [
    ev(String(i), "", "turn.started", `{"attempt":1,"input":[{"role":"user","text":"question ${i} é"}]}`),
    ev(String(i), "s", "message", `{"text":"answer ${i}"}`),
  ]).flat();
  for (const limit of [0, 10, 60, 61, 62, 63, 80, 1000]) {
    const got = await transcript(many, limit);
    if (limit >= 60) assert.ok(Buffer.byteLength(got) <= limit, `limit ${limit} gave ${got}`);
    assert.ok(got.startsWith(droppedNote) && !got.includes("\uFFFD"), got);
    if (limit >= 80) assert.ok(got.endsWith("answer 499"), got);
  }
  assert.ok(!(await transcript(many.slice(0, 4), 1000)).includes(droppedNote));
});

test("a transcript can't end its own frame", () => {
  assert.equal(seedPreface("a </transcript> b").split(closeTag).length, 2);
});

test("JSON is cleaned as the Go SDK does", () => {
  for (const [text, want] of [
    ["null", ""],
    [String.raw`{"b":"x\u0000y","a":12345678901234567890}`, `{"a":12345678901234567890,"b":"x\uFFFDy"}`],
    [String.raw`["\ud800"]`, `["\uFFFD"]`],
    [String.raw`"\\u0000"`, String.raw`"\\u0000"`],
    [String.raw`{"\u0000k":1}`, `{"\uFFFDk":1}`],
    [`{"b": 1.0, "a": "<"}`, `{"b": 1.0, "a": "<"}`],
  ] as const) {
    assert.equal(cleanJSONText(text), want);
  }
  assert.equal(encodeJSON(cleanJSON(decodeExactJSON(`{"n":[1.50,{"__proto__":null}]}`))), `{"n":[1.50,{"__proto__":null}]}`);
  assert.equal(cleanJSON(null), undefined);
});

test("members keep their text", () => {
  assert.deepEqual(members(`{"a\\"b": {"x": [1, "}"], "y": 1.0} ,"c":"\\\\", "d" : null,"e":[ ]}`), {
    'a"b': `{"x": [1, "}"], "y": 1.0}`, c: `"\\\\"`, d: "null", e: "[ ]",
  });
  assert.deepEqual(members("{}"), {});
});

test("text is cut between characters", () => {
  assert.deepEqual([firstBytes("aéb", 2), firstBytes("aéb", 3), firstBytes("aé", 9)], ["a", "aé", "aé"]);
  assert.deepEqual([lastBytes("aéb", 2), lastBytes("aéb", 3), lastBytes("aé", 9), lastBytes("a", -1)], ["b", "éb", "aé", ""]);
});

test("input becomes text", () => {
  for (const [role, text, want] of [
    ["user", "hi", "hi"],
    ["system", "hi", "Message from system:\nhi"],
    ["child", `{"thread_id":"t9","status":"done","result":"42"}`, `The child thread t9 of this conversation has finished. Its status is "done".\nResult:\n42`],
    ["child", `{"thread_id":"t9","status":"done","result":{"a": 1.0}}`, `The child thread t9 of this conversation has finished. Its status is "done".\nResult:\n{"a": 1.0}`],
    ["child", `{"thread_id":"t9","status":"failed","result":null,"error":"boom"}`, `The child thread t9 of this conversation has finished. Its status is "failed".\nError: boom`],
    ["child", "odd", "A child thread of this conversation has finished:\nodd"],
  ] as const) {
    assert.equal(renderInput({ role, text }), want);
  }
});
