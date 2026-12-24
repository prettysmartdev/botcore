// Runs the SDK against a real botcore and a real database. The runner is a process of its own,
// so that it can be killed.
//
// It needs BOTCORE_TEST_DATABASE_URL and bin/botcore, which `make build` makes.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import { createClient } from "@connectrpc/connect";
import type { Client } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-node";
import pg from "pg";

import { ClientService, SubmitMode } from "../gen/botcore/v1/client_pb.js";
import type { Event } from "../gen/botcore/v1/common_pb.js";

const database = process.env.BOTCORE_TEST_DATABASE_URL;
const required = process.env.BOTCORE_TEST_REQUIRE_DB === "1";
const bin = process.env.BOTCORE_BIN ?? fileURLToPath(new URL("../../../bin/botcore", import.meta.url));

const id = randomBytes(6).toString("hex");
const schema = `ts_${id}`;
const runtime = `ts-${id}`;
const token = "e2e-token";

let db: pg.Client;
let botcore: ChildProcess | undefined;
let url: string;
let api: Client<typeof ClientService>;
const logs: string[] = [];
const runners = new Set<ChildProcess>();

/** Waits until get returns something. */
async function until<T>(what: string, get: () => Promise<T | undefined> | T | undefined): Promise<T> {
  const deadline = performance.now() + 60_000;
  for (;;) {
    const got = await get();
    if (got !== undefined) return got;
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}\n${logs.join("")}`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

function program(path: string, args: string[], env: Record<string, string>): ChildProcess {
  const p = spawn(path, args, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
  p.stdout.on("data", (b: Buffer) => logs.push(b.toString()));
  p.stderr.on("data", (b: Buffer) => logs.push(b.toString()));
  return p;
}

async function ended(p: ChildProcess): Promise<number | null> {
  if (p.exitCode === null && p.signalCode === null) await new Promise((resolve) => p.once("exit", resolve));
  return p.exitCode;
}

/** What the runners told the test they are about to do. A step that is held gets no answer. */
const told: string[] = [];
const holding = new Set<string>();
const control = http.createServer((req, res) => {
  const what = decodeURIComponent(req.url!.slice(1));
  told.push(what);
  if (!holding.has(what)) return void res.end();
  const timer = setInterval(() => {
    if (holding.has(what)) return;
    res.end();
  }, 10);
  res.once("close", () => clearInterval(timer)); // also if the runner was killed
});

const times = (what: string) => told.filter((t) => t === what).length;

function startRunner(secret = token): ChildProcess {
  const p = program(process.execPath, ["--enable-source-maps", fileURLToPath(new URL("runner.js", import.meta.url))], {
    BOTCORE_URL: url,
    BOTCORE_TOKEN: secret,
    RUNTIME: runtime,
    TEST_URL: `http://127.0.0.1:${(control.address() as AddressInfo).port}/`,
  });
  runners.add(p);
  return p;
}

async function kill(p: ChildProcess, signal: NodeJS.Signals): Promise<number | null> {
  p.kill(signal);
  runners.delete(p);
  return ended(p);
}

const text = (b: Uint8Array) => new TextDecoder().decode(b);
const user = (input: string) => [{ role: "user", text: input }];

async function thread(): Promise<string> {
  return (await api.createThread({ scope: ["acme"], agent: { case: "runtime", value: runtime } })).threadId;
}

async function submit(threadId: string, input: string, mode = SubmitMode.QUEUE): Promise<string> {
  return (await api.submit({ threadId, input: user(input), mode })).turnId;
}

async function events(threadId: string): Promise<Event[]> {
  return (await api.listEvents({ threadId })).events;
}

/** Waits for the end of a turn, and returns the data of its last event. */
function end(threadId: string, turn: string): Promise<{ status: string; result?: unknown; error?: string }> {
  return until(`turn ${turn} to end`, async () => {
    const last = (await events(threadId)).find((e) => e.turnId === turn && e.type === "turn.ended");
    return last && JSON.parse(text(last.data));
  });
}

describe("a real botcore", { skip: !database && !required && "BOTCORE_TEST_DATABASE_URL is not set" }, () => {
  before(async () => {
    assert.ok(database, "BOTCORE_TEST_DATABASE_URL is not set");
    assert.ok(existsSync(bin), `${bin} is not there; run make build`);
    db = new pg.Client(database);
    await db.connect();
    await db.query(`CREATE SCHEMA ${schema}`);
    await db.query(`SET search_path TO ${schema}`);
    const own = new URL(database);
    own.searchParams.set("search_path", schema);

    await new Promise<void>((resolve) => control.listen(0, "127.0.0.1", resolve));
    const probe = http.createServer();
    await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
    const { port } = probe.address() as AddressInfo;
    await new Promise((resolve) => probe.close(resolve));

    const env = { BOTCORE_DATABASE_URL: own.href, BOTCORE_TOKEN: token };
    assert.equal(await ended(program(bin, ["migrate"], env)), 0, logs.join(""));
    botcore = program(bin, ["serve", "--listen", `127.0.0.1:${port}`, "--lease-ttl", "5s", "--sweep-interval", "100ms"], env);
    url = `http://127.0.0.1:${port}`;
    const transport = createConnectTransport({
      baseUrl: url,
      httpVersion: "1.1",
      interceptors: [
        (next) => (req) => {
          req.header.set("Authorization", `Bearer ${token}`);
          req.header.set("Botcore-Protocol-Version", "2");
          return next(req);
        },
      ],
    });
    api = createClient(ClientService, transport);
    await until("botcore", () => thread().then(() => true, () => undefined));
  });

  after(async () => {
    for (const p of [...runners, ...(botcore ? [botcore] : [])]) await kill(p, "SIGKILL");
    control.closeAllConnections();
    control.close();
    await db?.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db?.end();
  });

  test("a turn whose runner is killed twice", async () => {
    let runner = startRunner();
    const th = await thread();
    holding.add("model").add("pay");
    const turn = await submit(th, "crash");
    await until("the model step", () => times("model") === 1 || undefined);
    await kill(runner, "SIGKILL");
    holding.delete("model");

    runner = startRunner();
    await until("the payment", () => times("pay") === 1 || undefined);
    await kill(runner, "SIGKILL");

    runner = startRunner();
    const { status, result, error } = await end(th, turn);
    assert.equal(status, "done", error);
    assert.deepEqual([times("first"), times("model"), times("pay")], [1, 2, 1]);
    const log = await events(th);
    assert.deepEqual(result, {
      first: { big: Number("9007199254740993"), float: 1e21, small: 0.1, text: "<é>", bytes: "AQI=" },
      attempt: 2,
      paid: "unknown",
    });
    assert.deepEqual(
      log.map((e) => e.type),
      ["turn.started", "step.text", "note", "turn.started", "step.retried", "turn.started", "step.unknown", "turn.ended"],
    );
    assert.deepEqual([log[2]!.id, log[2]!.stepKey, text(log[2]!.data)], ["n1", "first", `{"n": 1}`]);

    // Exactly what a Go runner that returns the same values leaves in the database.
    const steps = await db.query("SELECT key, kind, state, attempts, value::text FROM steps WHERE turn_id = $1 ORDER BY created_at", [turn]);
    const first = `{"big": 9007199254740993, "text": "<é>", "bytes": "AQI=", "float": 1000000000000000000000, "small": 0.1}`;
    assert.deepEqual(steps.rows, [
      { key: "first", kind: "step", state: "done", attempts: 1, value: first },
      { key: "model", kind: "step", state: "done", attempts: 2, value: "2" },
      { key: "pay", kind: "step", state: "unknown", attempts: 1, value: null },
    ]);
    // The turn read the big number from the journal and passed it on, with all its digits.
    const ends = await db.query("SELECT result::text FROM turns WHERE id = $1", [turn]);
    assert.match(ends.rows[0].result, /"big": 9007199254740993[,}]/);
    await kill(runner, "SIGKILL");
  });

  test("a runner that is told to stop pauses its instances", async () => {
    let runner = startRunner();
    const th = await thread();
    assert.equal((await end(th, await submit(th, "count"))).result, 1);
    assert.equal((await end(th, await submit(th, "count"))).result, 2); // the same instance
    assert.equal(await kill(runner, "SIGTERM"), 0);
    runner = startRunner();
    assert.equal((await end(th, await submit(th, "count"))).result, 3); // restored from the ref
    await kill(runner, "SIGTERM");
  });

  describe("with one runner", () => {
    let runner: ChildProcess;
    before(() => void (runner = startRunner()));
    after(() => kill(runner, "SIGTERM"));

    test("a question parks the turn until it is answered", async () => {
      const th = await thread();
      const turn = await submit(th, "ask");
      await until("the turn to park", async () => (await events(th)).find((e) => e.type === "turn.parked"));
      const answer = new TextEncoder().encode(`{"yes": true}`);
      assert.ok((await api.answer({ threadId: th, turnId: turn, key: "deploy", answer })).accepted);
      assert.deepEqual(await end(th, turn), { status: "done", result: { answer: { yes: true } } });
      const question = (await events(th)).find((e) => e.type === "question")!;
      assert.deepEqual(JSON.parse(text(question.data)), { key: "deploy", question: { text: "Deploy?", data: ["yes", "no"] } });
    });

    test("spawn and join", async () => {
      const th = await thread();
      assert.deepEqual(await end(th, await submit(th, "family")), {
        status: "done",
        result: [
          { result: user("echo"), error: null },
          { result: null, error: "child thread ID failed: told to fail" },
        ],
      });
    });

    test("steer", async () => {
      const th = await thread();
      holding.add("steer");
      const turn = await submit(th, "steer");
      await until("the step", () => times("steer") === 1 || undefined);
      const steered = await api.submit({ threadId: th, input: user("left"), mode: SubmitMode.STEER });
      assert.ok(steered.steered);
      holding.delete("steer");
      assert.deepEqual((await end(th, turn)).result, user("left"));
    });

    test("cancel", async () => {
      const th = await thread();
      holding.add("wait");
      const turn = await submit(th, "wait");
      await until("the step", () => times("wait") === 1 || undefined);
      await api.cancel({ target: { case: "turnId", value: turn } });
      assert.equal((await end(th, turn)).status, "cancelled");
      holding.delete("wait");
    });

    test("a stored failure", async () => {
      const th = await thread();
      const turn = await submit(th, "refuse");
      assert.deepEqual(await end(th, turn), { status: "failed", error: "step pay failed: card refused" });
      const steps = await db.query("SELECT state, error, value FROM steps WHERE turn_id = $1", [turn]);
      assert.deepEqual(steps.rows, [{ state: "failed", error: "card refused", value: null }]);
    });

    test("history, and a deletion", async () => {
      const th = await thread();
      await end(th, await submit(th, "echo"));
      const { result } = await end(th, await submit(th, "history"));
      assert.deepEqual(result, ["turn.started", "turn.ended", "turn.started"]);
      await api.delete({ threadId: th });
      await until("the runtime to clean up", () => times(`deleted ${th}`) > 0 || undefined);
    });
  });

  test("a wrong token ends the runner", async () => {
    const p = startRunner("wrong");
    assert.equal(await ended(p), 1);
    assert.match(logs.join(""), /botcore refused the runner/);
  });
});
