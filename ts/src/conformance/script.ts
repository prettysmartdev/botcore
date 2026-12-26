// The scripted runtime of the conformance suite: a turn's input says what the turn does.
// conformance/README.md specifies the scripts, and every language's runner implements the same ones.

import { setTimeout as sleep } from "node:timers/promises";

import { BotcoreError, hasCode, StepError } from "@botcore/sdk/runtime";
import type { Capabilities, Child, Effect, Runtime, Session, Step, Thread, Turn } from "@botcore/sdk/runtime";

import type { Suite } from "./suite.js";

export interface Options {
  name: string;
  version?: string;
  capabilities: Capabilities;
  /** Whether a pause returns a ref, which names the runner. */
  pause?: boolean;
  runnerId: string;
  suite: Suite;
}

/** One command of a script. The README says which fields each uses. */
interface Op {
  op: string;
  key: string;
  as?: string;
  catch?: boolean;

  effect: Effect;
  value?: unknown;
  broken?: boolean;
  events?: { type: string; id?: string; data?: unknown }[];
  text?: string[];
  text_pause_ms?: number;
  refs?: Record<string, string>;
  fail?: string;
  gate?: string;
  deaf?: boolean;
  jobs?: { queue: string; kind?: string; data?: unknown }[];

  question: string;
  data?: unknown;
  runtime?: string;
  bot?: string;
  script: string;
  keys?: string[];
  after?: number;
  queue: string;
  kind?: string;
}

export function scripted({ name, version = "", capabilities, pause, runnerId, suite }: Options): Runtime {
  return {
    name,
    version,
    capabilities,
    async open({ id, scope, refs, lastSeq, epoch }: Thread, signal): Promise<Session> {
      await suite.note({ what: "open", thread: id, scope, refs, last_seq: lastSeq, epoch }, signal);
      let turns = 0;
      return {
        async runTurn(turn) {
          turns++;
          await suite.note({ what: "run", thread: id, turn: turn.id }, turn.signal);
          try {
            await new Run(suite, id, turn).script();
          } finally {
            const { aborted, reason } = turn.signal;
            if (aborted && !hasCode(reason, "parked")) {
              // Without the signal, which is over.
              await suite.note({ what: "stopped", thread: id, turn: turn.id, code: stopCode(reason) }).catch(() => {});
            }
          }
        },
        async pause(signal) {
          await suite.note({ what: "pause", thread: id }, signal);
          return pause ? { snap: `${runnerId} after ${turns}` } : {};
        },
        close: () => suite.note({ what: "close", thread: id }),
      };
    },
    deleted: ({ id, scope, refs }, signal) => suite.note({ what: "deleted", thread: id, scope, refs }, signal),
  };
}

function stopCode(reason: unknown): "cancelled" | "lease_lost" | "stopping" {
  if (hasCode(reason, "cancelled")) return "cancelled";
  return hasCode(reason, "lease_lost") ? "lease_lost" : "stopping";
}

/** One run of one turn. */
class Run {
  readonly #children = new Map<string, string>(); // thread ids by key, in the order of the spawns
  readonly #outcomes = Object.create(null) as Record<string, unknown>;
  #hasResult = false;

  constructor(
    readonly suite: Suite,
    readonly thread: string,
    readonly turn: Turn,
  ) {}

  async script(): Promise<void> {
    for (const { role, text } of this.turn.input) {
      if (role === "child") {
        this.#outcomes.child = JSON.parse(text);
        continue;
      }
      for (const op of parse(text)) {
        let outcome: unknown;
        try {
          outcome = await this.#do(op);
        } catch (err) {
          const caught = failure(err);
          if (!caught || !op.catch || this.turn.signal.aborted) throw err;
          outcome = caught;
        }
        if (op.as) this.#outcomes[op.as] = outcome ?? null;
      }
    }
    if (!this.#hasResult && Object.keys(this.#outcomes).length > 0) this.turn.setResult(this.#outcomes);
  }

  async #do(op: Op): Promise<unknown> {
    const { turn } = this;
    switch (op.op) {
      case "step":
        return turn.step(op.key, op.effect, (step) => this.#work(op, step));
      case "ask":
        return turn.ask(op.key, { text: op.question, data: op.data ?? undefined });
      case "spawn": {
        const child: Child = { input: op.script };
        if (op.runtime) child.runtime = op.runtime;
        if (op.bot) child.bot = op.bot;
        if (op.refs) child.refs = op.refs;
        const id = await turn.spawn(op.key, child);
        this.#children.set(op.key, id);
        return id;
      }
      case "join": {
        const ids = op.keys ? op.keys.map((key) => this.#children.get(key) ?? "") : [...this.#children.values()];
        const results = await turn.join(ids);
        return results.map(({ error, result }) => {
          if (error) return { error: hasCode(error, "cancelled") ? "cancelled" : "failed" };
          return { result: result ?? null };
        });
      }
      case "steer":
        return (await turn.steer(op.key)).map((m) => m.text);
      case "history": {
        const seen: string[] = [];
        for await (const e of turn.history(op.after)) seen.push(`${e.seq} ${e.type}`);
        return seen;
      }
      case "gate":
        return this.suite.pass(op.gate!, turn.signal);
      case "drain":
        if (!turn.signal.aborted) await new Promise((stopped) => turn.signal.addEventListener("abort", stopped, { once: true }));
        return null;
      case "result":
        turn.setResult(valueOf(op));
        this.#hasResult = true;
        return null;
      case "send":
        turn.send(op.queue, op.kind ?? "", op.data);
        return null;
      case "fail":
        throw new Error(op.fail);
      default:
        throw new Error(`the script has an unknown op ${JSON.stringify(op.op)}`);
    }
  }

  /** What the function of a step does. */
  async #work(op: Op, step: Step): Promise<unknown> {
    const signal = op.deaf ? undefined : step.signal;
    const { key, attempt, idempotencyKey } = step;
    await this.suite.ran({ thread: this.thread, turn: this.turn.id, key, attempt, idempotency_key: idempotencyKey }, signal);
    for (const [i, piece] of (op.text ?? []).entries()) {
      if (i > 0 && op.text_pause_ms) await sleep(op.text_pause_ms, undefined, signal && { signal });
      step.text(piece);
    }
    if (op.gate) await this.suite.pass(op.gate, signal);
    for (const { type, id, data } of op.events ?? []) step.emit(type, id ?? "", data);
    for (const [name, value] of Object.entries(op.refs ?? {})) step.setRef(name, value);
    for (const { queue, kind = "", data } of op.jobs ?? []) step.send(queue, kind, data);
    if (op.fail) throw new Error(op.fail);
    return valueOf(op);
  }
}

/** What an op returns: its value, or something whose encoding breaks. */
function valueOf({ broken, value = null }: Op): unknown {
  if (!broken) return value;
  const toJSON = () => {
    throw new Error("broken");
  };
  return { toJSON };
}

function parse(text: string): Op[] {
  let ops: unknown;
  try {
    ops = JSON.parse(text);
  } catch {
    // It is no array either.
  }
  if (!Array.isArray(ops)) throw new Error("the input is not a script");
  return ops as Op[];
}

/** The outcome of an op that failed and is caught, or undefined for an error that must not be. */
function failure(err: unknown): object | undefined {
  if (hasCode(err, "parked") || hasCode(err, "lease_lost") || hasCode(err, "cancelled")) return undefined;
  for (let e = err; e instanceof Error; e = e.cause) {
    if (e instanceof StepError) return { error: "step_failed", message: e.detail };
    if (e instanceof BotcoreError) return { error: e.code };
  }
  return { error: "other", message: err instanceof Error ? err.message : String(err) };
}
