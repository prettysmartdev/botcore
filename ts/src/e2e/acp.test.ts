// The ACP runtime against a real botcore and the agent that the Go SDK is tested with. Every
// scenario is played with a runner of each SDK, and both have to store the same.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";

import { inRepository, required, skip, text, World } from "./harness.js";

const temp = mkdtempSync(join(tmpdir(), "botcore-ts-acp-"));
const agent = join(temp, "testagent");
const goRunner = join(temp, "acprunner");
const directory = () => mkdtempSync(join(temp, "dir-"));

const hasGo = (() => {
  try {
    execFileSync("go", ["version"]);
    return true;
  } catch {
    return false;
  }
})();

/** Plays a scenario on a botcore of its own, because both runners have the same runtime's name. */
class Stage {
  readonly world = new World();
  readonly turns: string[] = [];
  th = "";
  #root = directory();
  readonly #shared: string;
  readonly #command: string;
  readonly #trace: string;
  readonly #go: boolean;
  #runner!: ChildProcess;

  constructor(go: boolean, { flags = "", copies = false }: Scenario) {
    this.#go = go;
    this.#shared = copies ? directory() : "";
    this.#trace = join(directory(), "trace");
    this.#command = `${agent} -trace ${this.#trace} ${flags}`;
  }

  async start(): Promise<void> {
    await this.world.start();
    this.run();
    this.th = await this.world.thread("acp");
  }

  run(): void {
    const env = {
      BOTCORE_URL: this.world.url, BOTCORE_TOKEN: this.world.token,
      EXAMPLE_ACP_COMMAND: this.#command, EXAMPLE_ACP_ROOT: this.#root, EXAMPLE_ACP_SHARED: this.#shared,
    };
    this.#runner = this.#go ? this.world.program(goRunner, [], env) : this.world.script("acprunner.js", env);
  }

  /** Ends the runner, and starts another, maybe on a machine with nothing on it. */
  async replace(how: "SIGKILL" | "SIGTERM", machine: "same machine" | "new machine"): Promise<void> {
    await this.world.kill(this.#runner, how);
    // The agents must not outlive it.
    await this.world.until("the agents to end", () => this.sent("start").every((pid) => !runs(Number(pid))) || undefined);
    if (machine === "new machine") this.#root = directory();
    this.run();
  }

  /** What the agents were sent of one kind. See the test agent. */
  sent(kind: string): string[] {
    const lines = existsSync(this.#trace) ? readFileSync(this.#trace, "utf8").trim().split("\n") : [];
    return lines.filter((l) => l.startsWith(`${kind} `)).map((l) => JSON.parse(l.slice(kind.length + 1)) as string);
  }

  /** Sends the lines as one text. */
  async submit(...lines: string[]): Promise<string> {
    const turn = await this.world.submit(this.th, lines.join("\n"));
    this.turns.push(turn);
    return turn;
  }

  async end(turn: string, status: string): Promise<void> {
    const end = await this.world.end(this.th, turn);
    assert.equal(end.status, status, `${end.error}\n${this.world.logs.join("")}`);
  }

  async must(...lines: string[]): Promise<void> {
    await this.end(await this.submit(...lines), "done");
  }

  /** Waits for the n-th question of a turn and answers it. */
  async answer(turn: string, n: number, answer: unknown): Promise<void> {
    const key = await this.world.until("a question", async () => {
      const questions = (await this.world.events(this.th)).filter((e) => e.turnId === turn && e.type === "question");
      return questions[n - 1]?.stepKey;
    });
    await this.world.api.answer({ threadId: this.th, turnId: turn, key, answer: new TextEncoder().encode(JSON.stringify(answer)) });
  }

  /** Waits until a turn has streamed a text. */
  async streamed(turn: string, want: string): Promise<void> {
    await this.world.until(`the text ${want}`, async () =>
      (await this.world.events(this.th)).some((e) => e.turnId === turn && e.type === "step.text" && text(e.data).includes(want)) || undefined);
  }

  async cancel(turn: string): Promise<void> {
    await this.world.api.cancel({ target: { case: "turnId", value: turn } });
  }

  /** The way the last session was restored. */
  path = async () => (await this.#last<{ path: string }>("acp.session")).path;
  /** The last message. */
  said = async () => (await this.#last<{ text: string }>("message")).text;

  async #last<T>(type: string): Promise<T> {
    const e = (await this.world.events(this.th)).findLast((e) => e.type === type);
    assert.ok(e, `no ${type} event`);
    return JSON.parse(text(e.data)) as T;
  }

  /**
   * What the database has of the thread, with its JSON as Postgres writes it. Ids that are random
   * are replaced by their number, and left out are times and how streamed text was cut.
   */
  async stored() {
    const rows = async (query: string) => (await this.world.db.query<Record<string, string | null>>(query, [this.th])).rows;
    const events = await rows("SELECT turn_id, step_key, type, id, data::text FROM events WHERE thread_id = $1 ORDER BY seq");
    const refs = await rows("SELECT key, value FROM refs WHERE thread_id = $1 ORDER BY key");
    const session = refs.find((r) => r.key === "acp.session")!.value!;
    assert.ok(!events.some((e) => e.data?.includes(session)), "an event has the value of a ref");
    const ids = [...this.turns.map((id, i) => [id, `turn-${i + 1}`]), [session, "session"], [this.th, "thread"]];
    const plain = (list: Record<string, string | null>[]) =>
      list.map((row) => {
        let line = Object.values(row).join(" ");
        for (const [id, name] of ids) line = line.replaceAll(id!, name!);
        return line.replace(/copy-\w+/, "copy");
      });
    const texts = Object.groupBy(events.filter((e) => e.type === "step.text"), (e) => `${e.turn_id} ${e.step_key}`);
    return {
      events: plain(events.filter((e) => e.type !== "step.text")),
      text: plain(Object.entries(texts).map(([step, pieces]) => ({ step, text: pieces!.map((p) => (JSON.parse(p.data!) as { text: string }).text).join("") }))),
      steps: plain(
        await rows(`SELECT s.turn_id, s.key, s.kind, s.effect, s.state, s.attempts, s.value::text, s.error
          FROM steps s JOIN turns t ON t.id = s.turn_id WHERE t.thread_id = $1 ORDER BY t.n, s.created_at`),
      ),
      ends: plain(await rows("SELECT id, status, attempts, result::text, error FROM turns WHERE thread_id = $1 ORDER BY n")),
      refs: plain(refs),
      prompts: this.sent("prompt"),
    };
  }
}

/** Reports whether a process runs. One that is dead and that nobody has asked about doesn't. */
function runs(pid: number): boolean {
  assert.ok(pid > 1);
  try {
    process.kill(pid, 0);
    return process.platform !== "linux" || !readFileSync(`/proc/${pid}/stat`, "utf8").includes(") Z ");
  } catch {
    return false;
  }
}

interface Scenario {
  /** The agent's. */
  flags?: string;
  /** Whether the workspaces are copied when a runner stops. */
  copies?: boolean;
  play(s: Stage): Promise<void>;
}

/** Loses the runner in the middle of the second prompt. The third has to know both. */
const lost = (flags: string, machine: "same machine" | "new machine", path: string): Scenario => ({
  flags,
  async play(s) {
    await s.must("remember blue", "tool one", "write notes.txt hi");
    const turn = await s.submit("remember red", "say half of it", "tool two", "hang");
    await s.streamed(turn, "hanging");
    await s.replace("SIGKILL", machine);
    await s.end(turn, "failed");
    await s.must("cat notes.txt", "recall");
    assert.match(await s.said(), /facts \[blue; red]/);
    assert.equal(await s.path(), path);
    // The interrupted prompt was not sent again.
    assert.deepEqual(s.sent("prompt").map((p) => p.split("\n")[0]), ["remember blue", "remember red", "cat notes.txt"]);
  },
});

const scenarios: Record<string, Scenario> = {
  "a turn is stored": {
    async play(s) {
      await s.must(
        "think h\u00e9 <mm> & \u2028", "think more", "tool build", "plan ship", "plan ship it", "usage 7", "mode fast", "commands", "commands",
        "say hello \ud83d\ude00 <b> & \u2028", "say bye",
      );
      await s.must("stream 4 400 part", "tool a", "sleep 1500", "tool b", "recall");
      await s.must("stop refusal");
      await s.must("fs");
      await s.end(await s.submit("stream 1"), "failed");
    },
  },
  "a request for permission is answered": {
    async play(s) {
      const yes = await s.submit("say I need this", "ask rm -rf <x>");
      await s.answer(yes, 1, { option: "maybe" });
      await s.answer(yes, 2, { option: "yes" });
      await s.end(yes, "done");
      assert.equal(await s.said(), "permission: yes");
      const no = await s.submit("ask again");
      await s.answer(no, 1, "no");
      await s.end(no, "done");
      const cancelled = await s.submit("ask deploy");
      await s.world.until("a question", async () => (await s.world.events(s.th)).some((e) => e.turnId === cancelled && e.type === "question") || undefined);
      await s.cancel(cancelled);
      await s.end(cancelled, "cancelled");
      await s.must("recall");
      assert.deepEqual(s.sent("permission cancelled"), ["deploy"]);
    },
  },
  "turns that fail": {
    flags: "-resume -load",
    async play(s) {
      await s.end(await s.submit("remember blue", "crash"), "failed");
      await s.end(await s.submit("fail out of <credit>"), "failed");
      await s.end(await s.submit("stop cancelled"), "failed");
      const turn = await s.submit("tool one", "hang");
      await s.streamed(turn, "hanging");
      await s.cancel(turn);
      await s.end(turn, "cancelled");
      await s.end(await s.submit("say x", "crash"), "failed");
      await s.must("recall");
      assert.equal(await s.path(), "resume");
    },
  },
  "a runner dies, and the agent resumes": lost("-resume -load", "same machine", "resume"),
  "a runner dies, and the agent loads": lost("-load", "same machine", "load"),
  "a runner dies, and the agent can do neither": lost("", "same machine", "seeded"),
  "a runner dies with its machine": lost("-resume -load", "new machine", "seeded"),
  "an agent moves with its files": {
    flags: "-load",
    copies: true,
    async play(s) {
      await s.must("remember blue");
      await s.replace("SIGTERM", "new machine");
      await s.must("remember red", "tool one");
      assert.equal(await s.path(), "load");
      await s.replace("SIGKILL", "new machine");
      await s.must("recall"); // the copy is older than the log
      assert.equal(await s.path(), "load");
      assert.match(await s.said(), /facts \[blue; red]/);
    },
  },
};

describe("the ACP runtime on a real botcore", { skip: skip || (!hasGo && !required && "Go is not installed"), concurrency: 2 }, () => {
  before(() => {
    const build = (to: string, module: string, path: string) =>
      execFileSync("go", ["build", "-o", to, path], { cwd: inRepository(module), stdio: ["ignore", "ignore", "inherit"] });
    build(agent, "sdk", "./acp/testagent");
    build(goRunner, "example", "./cmd/acprunner");
  });
  after(() => rmSync(temp, { recursive: true, force: true }));

  for (const [name, scenario] of Object.entries(scenarios)) {
    test(name, { timeout: 300_000 }, async (t) => {
      const play = async (go: boolean) => {
        const s = new Stage(go, scenario);
        t.after(() => s.world.stop());
        await s.start();
        await scenario.play(s);
        return s.stored();
      };
      const [ours, theirs] = await Promise.all([play(false), play(true)]);
      for (const what of ["events", "text", "steps", "ends", "refs", "prompts"] as const) assert.deepEqual(ours[what], theirs[what], what);
    });
  }
});
