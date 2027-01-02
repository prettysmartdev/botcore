import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import type { TestContext } from "node:test";
import { fileURLToPath } from "node:url";

import { client } from "@agentclientprotocol/sdk/unstable";

import { decodeExactJSON, duration, encodeJSON, hasCode } from "../core/index.js";
import type { Logger } from "../core/index.js";
import type { Runtime, Thread } from "../runtime/index.js";
import { start } from "../runtimetest/index.js";
import type { End, TestConfig, TestThread } from "../runtimetest/index.js";
import { decodeMessage, translate } from "./agent.js";
import { acp, Dir, eventTypes, refNames, transcript } from "./index.js";
import type { Config, Permission, Place, SessionInfo, Stop, Text, ToolCall, Workspace } from "./index.js";
import { makeRuntime } from "./runtime.js";

// The agent is the one that the Go SDK is tested with, built from sdk/acp/testagent. Its prompts
// say what it does.

const sdk = fileURLToPath(new URL("../../../sdk", import.meta.url));
const temporary = mkdtempSync(join(tmpdir(), "acptest-"));
const agent = join(temporary, "testagent");
before(() => void execFileSync("go", ["build", "-o", agent, "./acp/testagent"], { cwd: sdk, stdio: "inherit" }));
after(() => rmSync(temporary, { recursive: true, force: true }));

const directory = () => mkdtempSync(join(temporary, "dir-"));
const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };

interface Change {
  config?: Partial<Config>;
  bench?: TestConfig;
  wrap?: (rt: Runtime) => Runtime;
  /**
   * How long the runtime collects reports before it stores them, in ms. It is 10 unless it is set.
   * A test that expects reports to be stored as one needs more: between two of them, a busy
   * machine can keep the agent waiting for longer than that.
   */
  settle?: number;
}

/** A thread on the stand-in for botcore, and a runner with a runtime that runs the test agent. */
class Fixture {
  th!: TestThread;
  config: Config;
  readonly #wrap: (rt: Runtime) => Runtime;
  readonly #settle: number;

  constructor({ config, wrap = (rt) => rt, settle = 10 }: Change, flags: string[]) {
    this.#settle = settle;
    this.config = { name: "tester", command: [agent, ...flags], workspace: new Dir(directory()), logger: silent, ...config };
    this.#wrap = wrap;
  }

  runtime(): Runtime {
    return this.#wrap(makeRuntime(this.config, this.#settle));
  }

  startRunner(): void {
    this.th.startRunner(this.runtime());
  }

  /** Sends the lines as one text. */
  submit(...lines: string[]): string {
    return this.th.submit(lines.join("\n"));
  }

  async end(turn: string, status: End["status"]): Promise<End> {
    const end = await this.th.wait(turn);
    assert.equal(end.status, status, end.error);
    return end;
  }

  must(...lines: string[]): Promise<End> {
    return this.end(this.submit(...lines), "done");
  }

  /** Runs a turn that has to fail with an error that has want in it. */
  async fails(want: string, ...lines: string[]): Promise<void> {
    has((await this.end(this.submit(...lines), "failed")).error!, want);
  }

  /** The events of the last turn without its text pieces. */
  types(): string[] {
    const events = this.th.events();
    return events.filter((e) => e.turn === events.at(-1)!.turn && e.type !== "step.text").map((e) => e.type);
  }

  /** The data of the last event of a type. */
  find<T>(type: string): T {
    const e = this.th.events().findLast((e) => e.type === type);
    assert.ok(e, `no ${type} event`);
    return e.data as T;
  }

  get said(): string {
    return this.find<Text>(eventTypes.message).text;
  }

  /** Every message of the last turn. */
  get allSaid(): string {
    const events = this.th.events();
    const said = events.filter((e) => e.turn === events.at(-1)!.turn && e.type === eventTypes.message);
    return said.map((e) => (e.data as Text).text).join("\n");
  }

  path(want: SessionInfo["path"]): SessionInfo {
    const info = this.find<SessionInfo>(eventTypes.session);
    assert.equal(info.path, want, `tried ${info.tried}`);
    return info;
  }

  /** Checks that no event has the value of a ref, or one of the others. */
  noRefs(...others: string[]): void {
    const values = [...others, ...Object.values(this.th.refs()).map((r) => r.value)];
    for (const e of this.th.events()) assert.ok(!values.some((v) => v && e.json.includes(v)), `${e.type} ${e.json}`);
  }

  ref(name: string): string {
    return this.th.refs()[name]?.value ?? "";
  }
}

function has(text: string, ...want: string[]): void {
  for (const w of want) assert.ok(text.includes(w), `${JSON.stringify(text)} lacks ${JSON.stringify(w)}`);
}

async function fixture(t: TestContext, change: Change = {}, ...flags: string[]): Promise<Fixture> {
  const f = new Fixture(change, flags);
  f.th = await start(f.runtime(), change.bench);
  t.after(() => f.th.close());
  return f;
}

test("the configuration is checked", () => {
  const good: Config = { name: "a", command: ["b"], workspace: new Dir("c") };
  assert.deepEqual(acp(good).capabilities, {});
  const invalid = (err: unknown) => hasCode(err, "invalid");
  for (const bad of [{ name: "" }, { command: [] }, { command: [""] }, { workspace: undefined as never }, { transcriptLimit: -1 }, { startTimeout: NaN }]) {
    assert.throws(() => acp({ ...good, ...bad }), invalid);
  }
  assert.throws(() => new Dir(""), invalid);
});

test("a turn is stored", async (t) => {
  const f = await fixture(t, { settle: 3_600_000 });
  const turn = f.submit("think hmm", "tool build", "plan ship", "usage 7", "mode fast", "commands", "commands", "say hello", "say bye");
  const end = await f.end(turn, "done");
  assert.deepEqual(f.types(), [
    "turn.started", "acp.session", "thinking", "tool_call", "plan", "usage", "mode", "x.acp.available_commands_update",
    "message", "message", "acp.stop", "turn.ended",
  ]);
  const info = f.path("new");
  assert.deepEqual(f.find<ToolCall>("tool_call"), {
    id: "t-1-1", title: "build", kind: "execute", status: "completed", input: { arg: "build" }, output: "did build \uFFFD",
  });
  assert.deepEqual(f.find("usage"), { used: 7, size: 1000 });
  assert.deepEqual(f.find("acp.stop"), { reason: "end_turn", usage: { inputTokens: 1, outputTokens: 2, totalTokens: 3 } });
  assert.deepEqual(end.result, { text: "bye", stop_reason: "end_turn" });
  for (const s of f.th.steps(turn)) assert.deepEqual([s.effect, s.state, s.attempts], ["once", "done", 1], s.key);
  const session = f.ref(refNames.session);
  assert.ok(session);
  assert.deepEqual([f.ref(refNames.prompted), info.agent], [session, "testagent"]);

  // The instance is warm, so the next turn has the same session.
  await f.must("recall");
  assert.equal(f.said, "prompts 2, seeded false, facts []");
  assert.deepEqual(f.types(), ["turn.started", "message", "acp.stop", "turn.ended"]);
  f.noRefs();
});

test("a message is one step", async (t) => {
  const f = await fixture(t);
  await f.must("stream 4 400 part");
  assert.equal(f.said, "part1 part2 part3 part4 ");
  // The first piece is stored after a second, while the agent still writes.
  const pieces = f.th.events().filter((e) => e.type === "step.text");
  assert.equal(pieces.map((e) => (e.data as Text).text).join(""), f.said);
  assert.ok(pieces.length >= 2 && new Set(pieces.map((e) => e.stepKey)).size === 1);
});

test("a request for permission is a question", async (t) => {
  const f = await fixture(t);
  const turn = f.submit("ask rm -rf");
  const q = await f.th.question(turn);
  assert.equal(q.question.text, "The agent asks for permission: rm -rf");
  assert.deepEqual(q.question.data as Permission, {
    kind: "permission",
    tool_call: { id: "t-1-0", title: "rm -rf" },
    options: [{ id: "yes", name: "Allow", kind: "allow_once" }, { id: "no", name: "Reject", kind: "reject_once" }],
  });
  f.th.answer(turn, q.key, { option: "maybe" });
  f.th.answer(turn, (await f.th.question(turn)).key, { option: "yes" });
  await f.end(turn, "done");
  assert.equal(f.said, "permission: yes");
  // The call that needs the permission comes before the question, and a wrong answer makes a
  // second one.
  assert.deepEqual(f.types(), [
    "turn.started", "acp.session", "tool_call", "question", "answer", "question", "answer", "message", "acp.stop", "turn.ended",
  ]);
  assert.deepEqual(f.th.steps(turn).filter((s) => s.kind === "ask").map((s) => s.key), ["acp/ask/1", "acp/ask/1/2"]);

  const bare = f.submit("ask again");
  f.th.answer(bare, (await f.th.question(bare)).key, "no");
  await f.end(bare, "done");
  assert.equal(f.said, "permission: no");
});

test("a question without an answer", async (t) => {
  const f = await fixture(t, { bench: { askLimit: 50 } });
  await f.fails("its question got no answer", "ask deploy");
  assert.equal(f.find<Stop>("acp.stop").reason, "cancelled");
  await f.must("say still here");
});

describe("a cancel", () => {
  test("while the agent works", async (t) => {
    const f = await fixture(t);
    const turn = f.submit("tool one", "hang");
    await f.th.waitEvent(turn, "tool_call");
    await f.th.waitEvent(turn, "step.text");
    f.th.cancel(turn);
    await f.end(turn, "cancelled");
    // What the agent says after the cancel is still stored.
    assert.equal(f.said, "stopping");
    assert.equal(f.find<Stop>("acp.stop").reason, "cancelled");
    await f.must("recall");
    has(f.said, "prompts 2");
  });

  test("while it asks", async (t) => {
    const f = await fixture(t);
    const turn = f.submit("ask deploy");
    await f.th.question(turn);
    f.th.cancel(turn);
    await f.end(turn, "cancelled");
    await f.must("say still here");
    assert.deepEqual(f.types(), ["turn.started", "message", "acp.stop", "turn.ended"]);
  });

  test("that it ignores", async (t) => {
    const f = await fixture(t, { config: { cancelTimeout: 100 } }, "-load");
    const turn = f.submit("remember blue", "stubborn");
    await f.th.waitEvent(turn, "step.text");
    f.th.cancel(turn);
    await f.end(turn, "cancelled");
    await f.must("recall");
    f.path("load");
    has(f.said, "facts [blue]");
  });
});

test("the agent doesn't work on without a record", async (t) => {
  let broken = true;
  const wrap = (rt: Runtime): Runtime => ({
    ...rt,
    async open(thread, signal) {
      const session = await rt.open(thread, signal);
      return {
        close: () => session.close!(),
        runTurn: (turn) =>
          session.runTurn(
            new Proxy(turn, {
              get(to, name) {
                if (name !== "step") {
                  const value: unknown = Reflect.get(to, name, to);
                  return typeof value === "function" ? value.bind(to) : value;
                }
                return async (...args: Parameters<typeof turn.step>) => {
                  const value = await to.step(...args);
                  if (broken && args[0] !== "acp/session") throw new Error("the store is broken");
                  return value;
                };
              },
            }),
          ),
      };
    },
  });
  const f = await fixture(t, { wrap });
  await f.fails("the store is broken", "tool one", "hang");
  broken = false;
  await f.must("say ok");
});

describe("restoring", () => {
  for (const [name, flags, wipe, want, tried] of [
    ["resume first", ["-resume", "-load"], false, "resume", 0],
    ["load", ["-load"], false, "load", 0],
    ["the agent offers neither", [], false, "seeded", 0],
    ["the agent's files are gone", ["-resume", "-load"], true, "seeded", 2],
    ["the agent loads an empty session", ["-load", "-amnesia"], true, "seeded", 1],
  ] as const) {
    test(name, async (t) => {
      const f = await fixture(t, {}, ...flags);
      await f.must("remember blue", "say noted");
      const first = f.ref(refNames.session);
      await f.th.kill();
      if (wipe) rmSync((f.config.workspace as Dir).root, { recursive: true });
      f.startRunner();
      const before = f.th.events().length;
      await f.must("recall");
      const info = f.path(want);
      const seeded = want === "seeded";
      assert.equal(info.tried?.length ?? 0, tried, String(info.tried));
      has(f.said, "facts [blue]", `seeded ${seeded}`);
      assert.equal((info.transcript_bytes ?? 0) > 0, seeded);
      assert.equal(f.ref(refNames.session) === first, !seeded || flags.includes("-amnesia" as never));
      // What the agent replayed is not stored again.
      for (const e of f.th.events().slice(before)) assert.ok(!e.json.includes("replayed answer"), e.json);
      f.noRefs(first);
    });
  }
});

describe("an interrupted turn", () => {
  test("whose agent dies", async (t) => {
    const f = await fixture(t, {}, "-resume", "-load");
    await f.must("remember blue");
    await f.fails("the agent process ended (exit status 3)", "remember red", "say working", "crash");
    assert.equal(f.said, "working"); // the last words are stored
    // The same instance starts a new process.
    await f.must("recall");
    f.path("resume");
    has(f.said, "prompts 3", "facts [blue; red]");
  });

  test("that was the first", async (t) => {
    // No prompt has ended, so only load, which shows what is there, is used.
    const f = await fixture(t, {}, "-resume", "-load");
    await f.fails("exit status 3", "remember blue", "say x", "crash");
    await f.must("recall");
    assert.deepEqual(f.path("load").tried, ["resume: no prompt has ended in this session yet"]);
  });

  test("whose runner and workspace are lost", async (t) => {
    const f = await fixture(t, {}, "-resume", "-load");
    await f.must("remember blue", "write notes.txt hi");
    const lost = f.submit("remember red", "say half of it", "tool one", "hang");
    await f.th.waitEvent(lost, "tool_call");
    await f.th.kill();
    rmSync((f.config.workspace as Dir).root, { recursive: true });
    f.startRunner();
    await f.end(lost, "failed");
    await f.must("recall", "cat notes.txt");
    f.path("seeded");
    has(
      await transcript(f.th.events(), 1000),
      "facts [blue; red]", "prompts 1", "half of it", "[Tool] one (completed)", "was not finished", "notes.txt is missing",
    );
  });
});

test("a failed prompt keeps the transcript for the next", async (t) => {
  const f = await fixture(t);
  await f.must("remember blue");
  await f.th.kill();
  f.startRunner();
  await f.fails(`Internal error {"details":"out of credit"} (code -32603)`, "fail out of credit");
  await f.must("say ok");
  f.path("seeded");
  await f.must("say warm");
  assert.deepEqual(f.types(), ["turn.started", "message", "acp.stop", "turn.ended"]);
});

describe("an agent that can't start", () => {
  for (const [name, want, config, ...flags] of [
    ["no such command", "starting the agent: /does/not/exist: there is no such program, or no such directory", { command: ["/does/not/exist"] }],
    ["no such command on the path", "starting the agent: does-not-exist: there is no such program, or no such directory", { command: ["does-not-exist"] }],
    ["not a program", "starting the agent: /etc/passwd: it may not be run", { command: ["/etc/passwd"] }],
    ["wrong version", "the agent speaks version 7 of ACP, and this runtime only version 1", {}, "-protocol", "7"],
    ["needs a login", "session/new: the agent needs a login or a key: Authentication required (code -32000)", {}, "-auth"],
    ["ends at once", "initialize: the agent process ended (exit status 1)", { command: ["sh", "-c", "exit 1"] }],
    ["never answers", "initialize: the agent did not answer within 100ms", { command: ["sleep", "60"], startTimeout: 100 }],
  ] as [string, string, Partial<Config>, ...string[]][]) {
    test(name, async (t) => {
      const f = await fixture(t, { config }, ...flags);
      await f.fails(want, "say hi");
    });
  }
  test("but can with a login", async (t) => {
    await (await fixture(t, { config: { authMethod: "test" } }, "-auth")).must("say hi");
  });
});

describe("the mode", () => {
  for (const [name, config] of [["is the agent's own without a setting", {}], ["can be the one it starts in", { mode: "careful" }]] as const) {
    test(name, async (t) => {
      const f = await fixture(t, { config }, "-modes");
      await f.must("whichmode");
      assert.equal(f.said, "mode: careful");
    });
  }

  for (const [path, ...flags] of [["resume", "-resume"], ["load", "-load"], ["seeded"]] as [SessionInfo["path"], ...string[]][]) {
    test(`is set in a new session and in the next one: ${path}`, async (t) => {
      const f = await fixture(t, { config: { mode: "free" } }, "-modes", ...flags);
      await f.must("whichmode");
      f.path("new");
      assert.equal(f.said, "mode: free");
      await f.th.kill();
      f.startRunner();
      await f.must("whichmode");
      f.path(path);
      assert.equal(f.said, "mode: free");
    });
  }

  for (const [name, mode, want, ...flags] of [
    ["that the agent doesn't offer", "none-such", `session/set_mode: the agent doesn't offer the mode "none-such" for this session. It has: careful, free`, "-modes"],
    ["of an agent without modes", "free", "session/set_mode: Internal error"],
  ] as [string, string, string, ...string[]][]) {
    test(name, async (t) => {
      const trace = join(directory(), "trace");
      const f = await fixture(t, { config: { mode } }, "-trace", trace, ...flags);
      await f.fails(want, "say hi");
      // The same process must not get the next prompt either.
      await f.fails(want, "say hi");
      const noted = readFileSync(trace, "utf8");
      has(noted, "start");
      assert.ok(!noted.includes("prompt"), noted);
    });
  }

  // The session stays the thread's: nothing is seeded from the log, which has less than the agent
  // knows.
  for (const path of ["resume", "load"] as const) {
    for (const [how, want] of [
      ["refuse", "session/set_mode: Internal error"],
      ["dead", "session/set_mode: the agent did not answer within 2s"],
    ] as const) {
      test(`that can't be set after a ${path} keeps the session: ${how}`, async (t) => {
        const dir = directory();
        const [trace, stumbled] = [join(dir, "trace"), join(dir, "stumbled")];
        const config = { mode: "free", startTimeout: 2_000 };
        const f = await fixture(t, { config }, "-modes", `-${path}`, "-trace", trace, "-stumble", `${how}:${stumbled}`);
        await f.must("remember blue", "whichmode");
        const first = f.ref(refNames.session);
        assert.ok(first);
        await f.th.kill();
        f.startRunner();

        await f.fails(want, "say in the wrong mode");
        assert.ok(existsSync(stumbled));
        const noted = readFileSync(trace, "utf8");
        assert.ok(!noted.includes("in the wrong mode"), noted);
        assert.equal(f.ref(refNames.session), first);

        await f.must("recall", "whichmode");
        f.path(path);
        assert.equal(f.ref(refNames.session), first);
        has(f.allSaid, "facts [blue]", "seeded false", "mode: free");
      });
    }

    test(`is asked for again after a ${path} without an answer`, async (t) => {
      const stumbled = join(directory(), "stumbled");
      const logged: string[] = [];
      const logger: Logger = { ...silent, info: (message) => void logged.push(message) };
      const config = { mode: "free", startTimeout: 2_000, logger };
      const f = await fixture(t, { config }, "-modes", `-${path}`, "-stumble", `hang:${stumbled}`);
      await f.must("remember blue", "whichmode");
      const first = f.ref(refNames.session);
      await f.th.kill();
      f.startRunner();
      await f.must("recall", "whichmode");
      f.path(path);
      assert.ok(existsSync(stumbled));
      assert.equal(f.ref(refNames.session), first);
      has(f.allSaid, "facts [blue]", "mode: free");
      assert.equal(logged.filter((m) => m.includes("asking again")).length, 1);
    });
  }
});

test("the agent is offered no files", async (t) => {
  const f = await fixture(t);
  await f.must("fs");
  assert.equal(f.said, `fs: {"code":-32601,"message":"Method not found","data":{"method":"fs/read_text_file"}}`);
});

test("lines that are no messages are passed over", async (t) => {
  const warned: unknown[] = [];
  const logger: Logger = { ...silent, warn: (message) => void warned.push(message) };
  const f = await fixture(t, { config: { command: ["sh", "-c", `echo hello; echo '[1]'; echo; exec ${agent}`], logger } });
  await f.must("say hi");
  assert.equal(warned.length, 2);
});

/** A Workspace that keeps the thread's directory in shared storage. */
class Copies implements Workspace {
  readonly #local = new Dir(directory());
  constructor(readonly shared: string) {}

  async open(thread: Thread): Promise<Place> {
    const place = await this.#local.open(thread);
    const copy = thread.refs.copy;
    if (!copy) return place;
    cpSync(copy.value, place.dir, { recursive: true });
    return { ...place, asOf: copy.seq };
  }

  save(_: Thread, place: Place): Record<string, string> {
    const copy = mkdtempSync(join(this.shared, "copy-"));
    cpSync(place.dir, copy, { recursive: true });
    return { copy };
  }
}

async function movable(t: TestContext): Promise<{ f: Fixture; move: () => void }> {
  const shared = directory();
  const f = await fixture(t, { config: { workspace: new Copies(shared) } }, "-load");
  const move = () => {
    f.config = { ...f.config, workspace: new Copies(shared) };
    f.startRunner();
  };
  return { f, move };
}

test("a workspace brings the session along", async (t) => {
  const { f, move } = await movable(t);
  await f.must("remember blue");
  await f.th.stop();

  // A second host has the agent's own session, and nothing is missing.
  move();
  await f.must("remember red", "say on two");
  assert.equal(f.path("load").transcript_bytes, undefined);

  // It dies without a pause, so the copy is older than the log. The agent hears what it missed.
  const turn = f.submit("tool x", "hang");
  await f.th.waitEvent(turn, "tool_call");
  await f.th.kill();
  move();
  await f.end(turn, "failed");
  await f.must("recall");
  assert.ok(f.path("load").transcript_bytes);
  has(f.said, "facts [blue; red]");
  // Once told, it isn't told again.
  await f.must("recall");
  has(f.said, "facts [blue; red]");
});

test("an agent paused before it caught up", async (t) => {
  const { f, move } = await movable(t);
  await f.must("remember blue");
  await f.th.stop();
  move();
  await f.must("remember red");
  await f.th.kill();

  // The prompt with what the agent missed fails, and the copy that is made then is newer than what
  // the agent is known to know.
  move();
  await f.fails("no credit", "fail no credit");
  await f.th.stop();
  assert.notEqual(f.ref(refNames.behind), "");
  move();
  await f.must("recall");
  has(f.said, "blue; red");
  assert.ok(f.path("load").transcript_bytes);
  await f.th.stop();
  assert.equal(f.ref(refNames.behind), "");
});

test("a deleted thread", async (t) => {
  const f = await fixture(t);
  await f.must("write notes.txt hi");
  const dir = join((f.config.workspace as Dir).root, f.th.id);
  assert.ok(existsSync(join(dir, "notes.txt")));
  await f.th.delete();
  assert.ok(!existsSync(dir));
});

test("Dir takes only plain names", async () => {
  const dir = new Dir(directory());
  const thread = (id: string): Thread => ({ id, scope: [], refs: {}, lastSeq: 0, epoch: 1, leaseTtl: 0 });
  for (const id of ["", ".", "..", "../x", "a/b", "/etc"]) {
    await assert.rejects(dir.open(thread(id)), /can't be a directory name/);
    await assert.rejects(dir.delete(thread(id)), /can't be a directory name/);
  }
  const place = await dir.open(thread("th-1"));
  await dir.delete(thread("th-1"));
  await dir.delete(thread("th-1")); // the notice can come twice
  assert.ok(!existsSync(place.dir));
});

test("a child's result reaches the agent", async (t) => {
  const f = await fixture(t);
  await f.end(f.th.submit([{ role: "child", text: `{"thread_id":"t9","status":"done","result":"\\nsay got it"}` }]), "done");
  assert.equal(f.said, "got it");
});

// The Go SDK makes and checks this file. See TestUpdates there.
test("updates are stored as the Go SDK stores them", async (t) => {
  const cases = readFileSync(join(sdk, "acp/testdata/updates.jsonl"), "utf8").trim().split("\n");
  for (const line of cases) {
    const { name, in: update, out } = decodeExactJSON(line) as { name: string; in: unknown; out?: unknown };
    await t.test(name, async () => {
      const message = decodeMessage(encodeJSON({ method: "session/update", params: { sessionId: "s", update } }));
      let got: unknown;
      const app = client().onNotification("session/update", ({ params }) => {
        const item = translate(params.update);
        if (item?.kind === "event") got = { type: item.type, ...(item.id && { id: item.id }), data: item.data };
        if (item?.kind === "text") got = { type: "text", ...(item.id && { id: item.id }), data: item.text };
      });
      const refused = t.mock.method(console, "error", () => {}); // where the library says what it refuses
      const { readable, writable } = new TransformStream();
      const conn = app.connect({ readable, writable: new WritableStream() });
      const writer = writable.getWriter();
      await writer.write(message);
      await writer.close();
      await conn.closed;
      refused.mock.restore();
      assert.equal(canonical(got), canonical(out));
    });
  }
});

/** Encodes a value with the members of its objects in order. */
function canonical(value: unknown): string {
  const sort = (v: unknown): unknown =>
    Array.isArray(v) ? v.map(sort)
    : typeof v === "object" && v !== null && Object.getPrototypeOf(v) !== null
      ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, m]) => [k, sort(m)]))
    : v;
  return encodeJSON(sort(value));
}

test("durations read as in the Go SDK", () => {
  assert.deepEqual([100, 1000, 1500, 60_000, 90_000, 3_600_000].map(duration), ["100ms", "1s", "1.5s", "1m0s", "1m30s", "1h0m0s"]);
});
