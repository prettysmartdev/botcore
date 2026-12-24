import { createHash } from "node:crypto";

import { BotcoreError, decodeJSON, encodeJSON, errorText, hasCode, toError } from "../core/index.js";
import type { Event, Message } from "../core/index.js";
import { Scope, sleep } from "../wire/index.js";
import type { Begin, Conn, End, Held, Outcome, Result, TurnInfo } from "../wire/index.js";
import type { Hold } from "./hold.js";
import type { Log } from "./log.js";
import { StepError } from "./runtime.js";
import type { CallOptions, Child, ChildResult, Effect, Question, StepFunction, Turn } from "./runtime.js";
import { StepRun } from "./step.js";

// How many events history asks for at a time. 0 leaves it to botcore.
const historyPage = 0;

const quote = (s: string) => JSON.stringify(s);

/** Implements Turn. Every call it makes carries the thread's lease. */
export class TurnRun implements Turn {
  readonly id: string;
  readonly log: Log;
  // Ends when the turn has to stop.
  readonly #scope: Scope;
  readonly #conn: Conn;
  readonly #hold: Hold;
  readonly #input: Message[];
  readonly #onceBegun = new Set<string>();
  #result: { value: unknown } | undefined;
  #over = false;

  constructor(conn: Conn, hold: Hold, info: TurnInfo) {
    this.id = info.id;
    this.#input = info.input;
    this.#conn = conn;
    this.#hold = hold;
    this.log = hold.log.with({ turn: info.id });
    this.#scope = new Scope(hold.work.signal);
    hold.setTurn(info.id, this.#scope);
  }

  get signal(): AbortSignal {
    return this.#scope.signal;
  }

  get input(): Message[] {
    return this.#input.map((m) => ({ ...m }));
  }

  setResult(value: unknown): void {
    this.#result = { value };
  }

  /**
   * Decides how to end a turn whose runTurn threw err, or returned. It returns undefined
   * if botcore should hear nothing.
   */
  conclude(err: Error | undefined): End | undefined {
    const stopped = this.signal.aborted;
    const reason: unknown = this.signal.reason;
    // Whatever the turn left running has to stop too.
    this.#over = true;
    this.#scope.end(new Error("the turn is over"));

    if (hasCode(reason, "parked") || hasCode(err, "parked")) {
      this.log.debug("turn parked");
      this.#hold.handedBack();
      return undefined;
    }
    if (this.#hold.owned.ended || hasCode(err, "lease_lost")) {
      this.log.warn("lease lost, dropping the turn");
      this.#hold.loseLease();
      return undefined;
    }
    if (!err) {
      if (!this.#result) return { turn: this.id, status: "done" };
      try {
        return { turn: this.id, status: "done", result: encodeJSON(this.#result.value) };
      } catch (thrown) {
        return { turn: this.id, status: "failed", error: `encoding the turn's result: ${errorText(toError(thrown))}` };
      }
    }
    if (hasCode(reason, "cancelled")) return { turn: this.id, status: "cancelled" };
    if (stopped) {
      this.log.info("runner is stopping, leaving the turn to another one");
      return undefined;
    }
    this.log.warn("turn failed", { error: err });
    return { turn: this.id, status: "failed", error: errorText(err) };
  }

  async *history(after = 0, options?: CallOptions): AsyncGenerator<Event, void, undefined> {
    const scope = this.#bind(options);
    try {
      for (;;) {
        const { events, lastSeq } = await this.#conn.listEvents(scope.signal, this.#hold.lease.thread, after, historyPage);
        for (const e of events) {
          yield e;
          after = e.seq;
        }
        if (events.length === 0 || after >= lastSeq) return;
      }
    } finally {
      scope.end(undefined);
    }
  }

  /** Returns a scope that ends when the caller says so, or when the turn has to stop. */
  #bind(options: CallOptions | undefined): Scope {
    return new Scope(this.signal, options?.signal);
  }

  /** Makes a call under the lease, and acts on the errors that end the turn. */
  async call<T>(fn: (calls: Held) => Promise<T>): Promise<T> {
    try {
      return await fn(this.#hold.calls);
    } catch (err) {
      if (hasCode(err, "lease_lost")) this.#hold.loseLease();
      else if (hasCode(err, "parked")) this.#hold.park();
      throw err;
    }
  }

  async #begin(signal: AbortSignal, key: string, step: Begin["step"]): Promise<Outcome> {
    signal.throwIfAborted();
    return this.call((calls) => calls.beginStep(signal, { turn: this.id, key, step }));
  }

  /** Turns an outcome that needs no work by the runner into a result. */
  #settle(key: string, o: Outcome): string {
    switch (o.decision) {
      case "done":
        if ("error" in o.result) throw new StepError(key, o.result.error);
        return o.result.value;
      case "unknown":
        throw outcomeUnknown(key);
      case "parked":
        this.#hold.park();
        throw new BotcoreError("parked", "the turn is parked");
      default:
        throw new BotcoreError("internal", `botcore gave an answer for step ${quote(key)} that this SDK can't handle`, "update the SDK");
    }
  }

  /**
   * Begins a step whose work botcore does, and asks again for as long as botcore says
   * to wait. It returns the stored JSON, decoded.
   */
  async #await(key: string, step: Begin["step"], options: CallOptions | undefined): Promise<unknown> {
    const scope = this.#bind(options);
    try {
      for (;;) {
        const o = await this.#begin(scope.signal, key, step);
        if (o.decision !== "wait") return decode(this.#settle(key, o));
        await sleep(o.retryAfter > 0 ? o.retryAfter : 1_000, scope.signal);
      }
    } finally {
      scope.end(undefined);
    }
  }

  /**
   * Keeps a call that the turn didn't wait for from ending the process when it fails,
   * which is what Node does with an unhandled rejection. The other turns have nothing
   * to do with it.
   */
  #guarded<T>(call: Promise<T>): Promise<T> {
    call.catch((err: unknown) => {
      if (this.#over) this.log.warn("a call that the turn did not wait for failed", { error: err });
    });
    return call;
  }

  ask<T = unknown>(key: string, question: Question, options?: CallOptions): Promise<T> {
    return this.#guarded(this.#ask(key, question, options)) as Promise<T>;
  }

  async #ask(key: string, { text, data }: Question, options: CallOptions | undefined): Promise<unknown> {
    let question: string;
    try {
      question = encodeJSON({ text, data });
    } catch (err) {
      throw new Error(`encoding question ${quote(key)}: ${errorText(toError(err))}`, { cause: err });
    }
    return this.#await(key, { kind: "ask", question }, options);
  }

  steer(key: string, options?: CallOptions): Promise<Message[]> {
    return this.#guarded(this.#await(key, { kind: "steer" }, options).then((input) => (input ?? []) as Message[]));
  }

  spawn(key: string, child: Child, options?: CallOptions): Promise<string> {
    const { runtime = "", bot = "", input, refs = {} } = child;
    const step = { kind: "spawn" as const, runtime, bot, input: [{ role: "user", text: input }], refs };
    return this.#guarded(this.#await(key, step, options).then((v) => (v as { thread_id: string }).thread_id));
  }

  join(threads: string[], options?: CallOptions): Promise<ChildResult[]> {
    if (threads.length === 0) return Promise.resolve([]);
    const step = { kind: "join" as const, threads: [...threads] };
    return this.#guarded(this.#await(joinKey(threads), step, options).then((v) => (v as StoredChild[]).map(toChildResult)));
  }

  step<T>(key: string, effect: Effect, fn: StepFunction<T>, options?: CallOptions): Promise<T> {
    return this.#guarded(this.#step(key, effect, fn, options)) as Promise<T>;
  }

  async #step(key: string, effect: Effect, fn: StepFunction<unknown>, options: CallOptions | undefined): Promise<unknown> {
    const scope = this.#bind(options);
    try {
      return decode(await this.#runStep(scope.signal, key, effect, fn));
    } finally {
      scope.end(new Error("the step is over"));
    }
  }

  async #runStep(signal: AbortSignal, key: string, effect: Effect, fn: StepFunction<unknown>): Promise<string> {
    const o = await this.#begin(signal, key, { kind: "step", effect });
    if (o.decision !== "run") return this.#settle(key, o);
    // botcore allows a repeated beginStep under the same lease, because it can't tell a
    // lost answer from a second call. Here the difference is known.
    if (effect === "once") {
      if (this.#onceBegun.has(key)) throw outcomeUnknown(key);
      this.#onceBegun.add(key);
    }

    const step = new StepRun(this, key, o.attempt, signal);
    let value: string;
    try {
      let result: unknown;
      try {
        result = await fn(step);
      } finally {
        await step.stop();
      }
      value = step.encode(result);
    } catch (thrown) {
      throw await this.#stepFailed(step, effect, thrown);
    }

    // From here on the work is done, so it is stored even if the turn was cancelled or
    // the runner began to stop meanwhile.
    let flushed: unknown;
    try {
      await step.flush(this.#hold.owned.signal, true);
    } catch (err) {
      flushed = new Error(`storing the text of step ${quote(key)}: ${errorText(toError(err))}`, { cause: err });
      if (effect !== "once" || hasCode(err, "lease_lost")) throw flushed;
    }
    try {
      await this.#commit(step, { value });
    } catch (err) {
      throw new Error(`storing the result of step ${quote(key)}: ${errorText(toError(err))}`, { cause: err });
    }
    if (flushed) throw flushed;
    return value;
  }

  /** Stores the failure of a step if that is due, and returns the error to throw. */
  async #stepFailed(step: StepRun, effect: Effect, thrown: unknown): Promise<unknown> {
    if (this.signal.aborted) {
      // The work was probably cut short. Whether it took effect isn't known, so nothing
      // is stored that says it failed.
      return thrown instanceof Error && thrown.name === "AbortError" ? this.signal.reason : thrown;
    }
    if (effect !== "once") return thrown;
    const message = errorText(toError(thrown));
    try {
      await step.flush(this.#hold.owned.signal, true);
    } catch (err) {
      this.log.warn("storing the text of a failed step failed", { step: step.key, error: err });
    }
    try {
      await this.#commit(step, { error: message });
    } catch (err) {
      return new Error(`step ${quote(step.key)} failed (${message}), and storing that failed: ${errorText(toError(err))}`, { cause: err });
    }
    return new StepError(step.key, message);
  }

  /**
   * Stores a finished step. The events and refs of a failed one are left out: they
   * describe work that did not come to its end.
   */
  #commit(step: StepRun, result: Result): Promise<void> {
    const added = "error" in result ? { events: [], refs: {} } : { events: step.events, refs: step.refs };
    return this.call((calls) => calls.commitStep(this.#hold.owned.signal, { turn: this.id, key: step.key, result, ...added }));
  }
}

function outcomeUnknown(key: string): BotcoreError {
  return new BotcoreError("outcome_unknown", `step ${quote(key)} began earlier and never reported back, so its outcome is unknown`);
}

/** Decodes what a step stored. There is nothing if the step stored nothing. */
function decode(json: string): unknown {
  return json === "" ? undefined : decodeJSON(json);
}

interface StoredChild {
  thread_id: string;
  status: string;
  result?: unknown;
  error?: string;
}

function toChildResult(c: StoredChild): ChildResult {
  const out: ChildResult = { thread: c.thread_id };
  if (c.result !== undefined) out.result = c.result;
  if (c.status === "cancelled") {
    out.error = new BotcoreError("cancelled", `child thread ${c.thread_id}: the turn was cancelled`);
  } else if (c.status !== "done") {
    out.error = new Error(`child thread ${c.thread_id} ${c.status}: ${c.error ?? ""}`);
  }
  return out;
}

/** Gives the same threads in the same order the same key on every run, and in every SDK. */
function joinKey(threads: string[]): string {
  const hash = createHash("sha256");
  for (const id of threads) hash.update(`${id}\n`);
  return `join/${hash.digest("hex").slice(0, 16)}`;
}
