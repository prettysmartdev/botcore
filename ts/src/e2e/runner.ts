// The runner that botcore.test.ts starts and kills. Its turns do what their input says. Before a
// step does its work it tells the test, which counts and can make it wait.

import { hasCode, run } from "@botcore/sdk/runtime";
import type { Runtime, Session, Thread, Turn } from "@botcore/sdk/runtime";

import "./orphan.js";

const env = (name: string): string => {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
};

/** Tells the test and waits until it lets the work go on. */
async function tell(what: string, signal: AbortSignal): Promise<void> {
  await fetch(new URL(encodeURIComponent(what), env("TEST_URL")), { method: "POST", signal });
}

const scripts: Record<string, (turn: Turn) => Promise<unknown>> = {
  async crash(turn) {
    const first = await turn.step("first", "pure", async (step) => {
      await tell("first", step.signal);
      step.text("some ");
      step.text("text");
      step.emit("note", "n1", { n: 1n });
      step.setRef("first", "done");
      return { big: 9007199254740993n, float: 1e21, small: 0.1, text: "<é>", bytes: new Uint8Array([1, 2]), none: undefined };
    });
    const attempt = await turn.step("model", "idempotent", async (step) => {
      await tell("model", step.signal);
      return step.attempt;
    });
    let paid: unknown;
    try {
      paid = await turn.step("pay", "once", async (step) => {
        await tell("pay", step.signal);
        return "paid";
      });
    } catch (err) {
      if (!hasCode(err, "outcome_unknown")) throw err;
      paid = "unknown";
    }
    return { first, attempt, paid };
  },

  async ask(turn) {
    return { answer: await turn.ask("deploy", { text: "Deploy?", data: ["yes", "no"] }) };
  },

  async family(turn) {
    const children = await Promise.all(
      ["echo", "fail"].map((input) => turn.spawn(input, { runtime: env("RUNTIME"), input, refs: { from: turn.id } })),
    );
    const results = await turn.join(children);
    return results.map((r) => ({ result: r.result ?? null, error: r.error?.message.replace(r.thread, "ID") ?? null }));
  },

  /** Writes until the test lets it finish. */
  async talk(turn) {
    let said = "";
    await turn.step("reply", "pure", async (step) => {
      const say = (text: string) => {
        said += text;
        step.text(text);
      };
      let done = false;
      const told = tell("talk", step.signal).finally(() => (done = true));
      for (let i = 0; !done; i++) {
        say(`${i} é漢🌍 `);
        await new Promise((resolve) => setTimeout(resolve, 15));
      }
      await told;
      say("The end.");
    });
    return said;
  },

  async echo(turn) {
    return turn.input;
  },

  async fail() {
    throw new Error("told to fail");
  },

  async refuse(turn) {
    await turn.step("pay", "once", () => {
      throw new Error("card refused");
    });
  },

  async steer(turn) {
    await turn.step("work", "pure", (step) => tell("steer", step.signal));
    return turn.steer("s1");
  },

  async wait(turn) {
    await turn.step("work", "pure", (step) => tell("wait", step.signal));
  },

  async history(turn) {
    const types = [];
    for await (const e of turn.history()) types.push(e.type);
    return types;
  },
};

const runtime: Runtime = {
  name: env("RUNTIME"),
  version: "1",
  capabilities: { replay: true, steer: true, park: true },
  open(thread: Thread): Session {
    let turns = Number(thread.refs.turns?.value ?? 0);
    return {
      async runTurn(turn) {
        turns++;
        const name = turn.input[0]!.text;
        turn.setResult(name === "count" ? turns : await scripts[name]!(turn));
      },
      pause: () => ({ turns: String(turns) }),
    };
  },
  deleted: (thread, signal) => tell(`deleted ${thread.id}`, signal),
};

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await run({ url: env("BOTCORE_URL"), token: env("BOTCORE_TOKEN"), runtimes: [runtime], signal: stop.signal });
