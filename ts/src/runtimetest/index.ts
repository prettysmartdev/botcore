/**
 * Lets the author of a runtime test it without a botcore or a database. It runs the real
 * runner against a stand-in for botcore in the same process, with one thread for the test to
 * work with:
 *
 * ```ts
 * const th = await start(myRuntime);
 * const turn = th.submit("hello");
 * assert.equal((await th.wait(turn)).status, "done");
 * await th.close();
 * ```
 *
 * The stand-in keeps a journal, a log and refs. It parks turns or makes them wait, hands steer
 * input on, and lets a test stop or kill the runner and start another, which takes the thread
 * over with a higher epoch. The old one's writes are refused from then on.
 *
 * It is a stand-in and not botcore's engine. It is meant to follow the engine's rules as far as
 * one runtime and one thread can see them, but nothing proves that it does, so a runtime also
 * needs a test against a real botcore. It differs in these ways:
 *
 * - Nothing is stored, and there is one thread and one runner at a time. There are no bots,
 *   limits on queues or trees, or tokens. Only a ref has a limit of its size, so a result or an
 *   event that botcore refuses as too large passes here.
 * - Jobs go nowhere. `jobs` returns what was stored.
 * - A spawned child doesn't run. The test says how it ended, with `endChild`.
 * - A killed runner loses its lease at once instead of when it runs out, and its instances are
 *   closed, which a real crash would not do.
 * - The order of events that have nothing to do with each other can differ.
 *
 * The methods that wait throw if something doesn't happen within 10 seconds.
 *
 * @packageDocumentation
 */

import "../guard/runtimetest.js";

import { encodeJSON } from "../core/index.js";
import type { Event, Message } from "../core/index.js";
import { run } from "../runtime/index.js";
import type { Logger, Question, Ref, Runtime } from "../runtime/index.js";
import { crashed } from "../wire/index.js";
import { serve } from "../wiretest/index.js";
import type { Served } from "../wiretest/index.js";
import { Botcore, threadId } from "./botcore.js";
import type { ChildRecord, End, JobRecord, StepRecord } from "./botcore.js";

export type { ChildRecord, End, JobRecord, StepRecord } from "./botcore.js";

// How long anything may take before the test fails.
const patience = 10_000;

const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };

/** Changes the defaults, which are fine for most tests. All times are in milliseconds. */
export interface TestConfig {
  scope?: string[];
  /** What the thread starts with, as it would from a bot. */
  refs?: Record<string, string>;
  /** As in the runner's config. Below 0, the instance is paused and closed after every turn. */
  idleTimeout?: number;
  /** As in the runner's config. */
  pauseTimeout?: number;
  /**
   * How long a question may wait for its answer if the runtime can't park. The default is 15
   * minutes.
   */
  askLimit?: number;
  /**
   * The runtimes that a turn may start children on besides its own, as `botcore token create
   * runner --spawn` lists them. Any other spawn is refused with the code `denied`. Without it all
   * are allowed, and an empty list allows only the runtime itself. There are no bots here, so to
   * allow a bot, list its name.
   */
  spawns?: string[];
  /** The runner's logger. By default nothing is logged. */
  logger?: Logger;
}

/** Makes a thread for the runtime and starts a runner. Close it at the end of the test. */
export async function start(runtime: Runtime, config: TestConfig = {}): Promise<TestThread> {
  const { scope = [], refs = {}, askLimit = 15 * 60_000, spawns } = config;
  const botcore = new Botcore(runtime.name, { scope, refs, askLimit, ...(spawns && { spawns }) });
  const th = new TestThread(botcore, await serve(botcore), runtime.name, config);
  th.startRunner(runtime);
  return th;
}

/** A thread on the stand-in, and the runner that works for it. Get one from {@link start}. */
export class TestThread {
  readonly id: string = threadId;

  readonly #b: Botcore;
  readonly #served: Served;
  readonly #name: string;
  readonly #config: TestConfig;
  #started = 0;
  #running: { id: string; stop: AbortController; done: Promise<void> } | undefined;
  #failure: unknown;

  /** @internal */
  constructor(botcore: Botcore, served: Served, name: string, config: TestConfig) {
    this.#b = botcore;
    this.#served = served;
    this.#name = name;
    this.#config = config;
  }

  /** Kills the runner, if there is one, and stops the stand-in. */
  async close(): Promise<void> {
    if (this.#running) await this.kill();
    this.#b.close();
    await this.#served.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /**
   * Starts another runner, after `stop` or `kill`. Give it a new value of the runtime to be sure
   * that nothing survives in memory. It must have the same name. A turn that was running or
   * parked goes on only if it also has the same version.
   */
  startRunner(runtime: Runtime): void {
    if (this.#running) throw new Error("runtimetest: there is a runner already; call stop or kill first");
    if (runtime.name !== this.#name) {
      throw new Error(`runtimetest: the thread belongs to runtime "${this.#name}", not "${runtime.name}"`);
    }
    const id = `runner-${++this.#started}`;
    const stop = new AbortController();
    this.#b.addRunner(id);
    const { idleTimeout, pauseTimeout, logger = silent } = this.#config;
    const done = run({
      url: this.#served.url,
      token: "runtimetest",
      runnerId: id,
      runtimes: [runtime],
      signal: stop.signal,
      logger,
      ...(idleTimeout !== undefined && { idleTimeout }),
      ...(pauseTimeout !== undefined && { pauseTimeout }),
    }).catch((err: unknown) => {
      this.#failure = err;
    });
    this.#running = { id, stop, done };
  }

  /**
   * Stops the runner as a deploy would: a running turn is told to stop, the instance is paused
   * and closed, and the thread is given up with its refs.
   */
  stop(): Promise<void> {
    return this.#end(false, patience + (this.#config.pauseTimeout || 30_000));
  }

  /**
   * Makes the runner lose the thread, as in a crash. `pause` is not called. What the instance
   * still tries to store is refused, and its signals end. It returns when the instance is
   * closed.
   */
  kill(): Promise<void> {
    return this.#end(true, patience);
  }

  async #end(kill: boolean, limit: number): Promise<void> {
    const r = this.#running;
    if (!r) throw new Error("runtimetest: there is no runner");
    this.#running = undefined;
    this.#b.retire(r.id, kill);
    r.stop.abort(kill ? crashed : undefined);
    const why = "runtimetest: the runner didn't stop; does a method of the runtime go on after its signal has ended?";
    await within(limit, r.done, () => why);
    if (this.#failure) throw this.#failure;
  }

  /** Sends a text as the user, or messages, for a new turn. It returns the turn's id. */
  submit(input: string | Message[]): string {
    return this.#b.submit(typeof input === "string" ? [{ role: "user", text: input }] : input);
  }

  /**
   * Sends a text as the user to the running turn. If no turn is running, or the runtime can't
   * steer, it becomes a new turn and `steered` is false.
   */
  steer(text: string): { turn: string; steered: boolean } {
    return this.#b.steer([{ role: "user", text }]);
  }

  /** Cancels a turn. It does nothing if the turn has ended. */
  cancel(turn: string): void {
    this.#b.cancel(turn);
  }

  /** Waits until the turn has a question without an answer, and returns the first of them. */
  question(turn: string): Promise<{ key: string; question: Question }> {
    return this.#await(`a question from ${turn}`, () => this.#b.openQuestion(turn));
  }

  /** Answers a question, with a value that is sent as JSON. */
  answer(turn: string, key: string, answer: unknown): void {
    if (!this.#b.answer(turn, key, encodeJSON(answer))) {
      throw new Error(`runtimetest: turn ${turn} has no question "${key}" that waits for an answer`);
    }
  }

  /** Waits until a turn has ended. */
  wait(turn: string): Promise<End> {
    return this.#await(`${turn} to end`, () => this.#b.turn(turn)?.end);
  }

  /**
   * Waits until the turn has an event of a type in the log, and returns the first. botcore's own
   * types include "turn.started", "turn.requeued", "turn.parked", "question",
   * "question.expired" and "step.text".
   */
  waitEvent(turn: string, type: string): Promise<Event> {
    return this.#await(`event ${type} of ${turn}`, () => this.#b.events.find((e) => e.turn === turn && e.type === type));
  }

  /**
   * Waits until no runner holds the thread, so that its refs are final: after the idle timeout, or
   * when a turn has parked.
   */
  async waitReleased(): Promise<void> {
    await this.#await("the thread to be given up", () => this.#b.owner === "" || undefined);
  }

  /** The thread's log so far. */
  events(): Event[] {
    return [...this.#b.events];
  }

  /** The refs as the next `open` would get them. */
  refs(): Record<string, Ref> {
    return { ...this.#b.refs };
  }

  /** A turn's journal, in the order the steps first began. */
  steps(turn: string): StepRecord[] {
    return (this.#b.turn(turn)?.steps ?? []).map(({ key, kind, effect, state, attempts, result, error }) => ({
      key,
      kind,
      state,
      attempts,
      ...(effect && { effect }),
      ...(result !== undefined && { result }),
      ...(error !== undefined && { error }),
    }));
  }

  /** The jobs that were stored, in order. */
  jobs(): JobRecord[] {
    return [...this.#b.jobs];
  }

  /** The threads that were spawned, in order. */
  children(): ChildRecord[] {
    return this.#b.children.map(({ end: _, ...child }) => child);
  }

  /**
   * Says how a child's turn ended. The parent gets that from `join` or, if its runtime can't park,
   * as a new turn.
   */
  endChild(id: string, end: End): void {
    if (!this.#b.endChild(id, end)) throw new Error(`runtimetest: there is no child "${id}" that is still running`);
  }

  /**
   * Deletes the thread and waits until the runtime has cleaned up. The runtime's `deleted` is called
   * again after an error, and as with a real botcore it can also be called again after it worked.
   */
  async delete(): Promise<void> {
    this.#b.delete();
    const repeat = setInterval(() => this.#b.delete(), 200);
    try {
      await this.#await("the runtime to clean up the deleted thread", () => this.#b.cleaned || undefined);
    } finally {
      clearInterval(repeat);
    }
  }

  /** Waits until get returns something. */
  async #await<T>(what: string, get: () => T | undefined): Promise<T> {
    const deadline = performance.now() + patience;
    for (;;) {
      if (this.#failure) throw this.#failure;
      const got = get();
      if (got !== undefined) return got;
      const late = () => `runtimetest: timed out waiting for ${what}\n${this.#b.describe()}`;
      await within(deadline - performance.now(), this.#b.changed(), late);
    }
  }
}

/** Waits for a promise, and throws if that takes longer than ms. */
async function within(ms: number, promise: Promise<void>, why: () => string): Promise<void> {
  let t: NodeJS.Timeout | undefined;
  const late = new Promise<never>((_, reject) => {
    t = setTimeout(() => reject(new Error(why())), ms);
  });
  try {
    await Promise.race([promise, late]);
  } finally {
    clearTimeout(t);
  }
}
