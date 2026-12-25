// What the tests of the runner share. There are no tests in this file.

import assert from "node:assert/strict";
import { after } from "node:test";
import type { TestContext } from "node:test";

import type { Assignment, Save } from "../wire/index.js";
import { Server, until } from "../wiretest/index.js";
import type { Hooks } from "../wiretest/index.js";
import { run } from "./index.js";
import type { Config, Logger, Runtime, Session, Thread, Turn } from "./index.js";

export const longTTL = 60_000;

export const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };

/** The assignment of a turn on a thread. */
export function on(thread: string, epoch: number, turn: string, ttl = longTTL): Assignment {
  return {
    lease: { thread, epoch: BigInt(epoch), runnerId: "r1" },
    ttl,
    thread: { id: thread, scope: ["acme"], runtime: "agent", lastSeq: 9, refs: { box: { value: "b1", seq: 5 } } },
    turn: { id: turn, input: [{ role: "user", text: "hi" }] },
  };
}

/** Behaviour of a Box. All of it is optional. */
export interface Script {
  open?(thread: Thread, signal: AbortSignal): Promise<void> | void;
  run?(turn: Turn, thread: string): Promise<void> | void;
  pause?(signal: AbortSignal): Promise<Record<string, string> | void> | Record<string, string> | void;
  deleted?(thread: Thread, signal: AbortSignal): Promise<void> | void;
}

/**
 * A runtime that writes down what happens to it, with what the runner saves, in one
 * list.
 */
export class Box implements Runtime {
  readonly name = "agent";
  readonly version = "v7";
  readonly calls: string[] = [];

  constructor(
    readonly script: Script = {},
    readonly capabilities = { replay: true, steer: true },
  ) {}

  /** A hook that notes each saveRefs. */
  readonly saves = (l: { thread: string }, s: Save): void => {
    this.calls.push(`save ${l.thread} ${JSON.stringify(s.refs)} release=${s.release}`);
  };

  async open(thread: Thread, signal: AbortSignal): Promise<Session> {
    this.calls.push(`open ${thread.id}`);
    await this.script.open?.(thread, signal);
    return {
      runTurn: async (turn) => {
        this.calls.push(`run ${turn.id}`);
        await this.script.run?.(turn, thread.id);
      },
      pause: async (pausing) => {
        this.calls.push(`pause ${thread.id}`);
        try {
          if (this.script.pause) return await this.script.pause(pausing);
          return { snap: thread.id };
        } finally {
          if (signal.aborted) this.calls.push("the signal from open ended early");
        }
      },
      close: () => void this.calls.push(`close ${thread.id}`),
    };
  }

  async deleted(thread: Thread, signal: AbortSignal): Promise<void> {
    this.calls.push(`deleted ${thread.id}`);
    await this.script.deleted?.(thread, signal);
  }

  /** Waits for as many calls and compares them. */
  async expect(...want: string[]): Promise<void> {
    await until("the last call", () => this.calls.length >= want.length).catch(() => {});
    assert.deepEqual(this.calls, want);
  }

  closed(thread = "th"): Promise<void> {
    return until(`${thread} to close`, () => this.calls.includes(`close ${thread}`));
  }
}

const running: { stop(): Promise<void>; s: Server }[] = [];

after(async () => {
  for (const { stop, s } of running) {
    await stop();
    await s.close();
  }
});

/**
 * Runs a runner until stop is called, which waits for it, or the tests of the file are
 * over. It keeps no thread between turns, unless change says otherwise.
 */
export async function start(
  runtime: Runtime,
  hooks: Hooks = {},
  change: Partial<Config> = {},
): Promise<{ s: Server; stop(): Promise<void> }> {
  const s = await Server.start(hooks);
  const stopping = new AbortController();
  const done = run({
    url: s.url,
    token: "secret",
    runnerId: "r1",
    runtimes: [runtime],
    maxThreads: 3,
    idleTimeout: -1,
    logger: silent,
    signal: stopping.signal,
    ...change,
  });
  done.catch(() => {}); // stop reports it
  const stop = async () => {
    stopping.abort();
    const late = new Promise<never>((_, reject) => setTimeout(() => reject(new Error("run didn't stop")), 60_000).unref());
    await Promise.race([done, late]);
  };
  running.push({ stop, s });
  return { s, stop };
}

/**
 * Replaces the clock and the timers. pass lets time go by in small steps until ok returns true, and
 * returns how much that took. In between the calls over the network get their turn. What waits by
 * itself, like Box.expect, would wait for ever. A test ends its runner before the clock goes back.
 */
export function clock(t: TestContext) {
  let time = performance.now();
  t.mock.method(performance, "now", () => time);
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const settle = async () => {
    for (let i = 0; i < 20; i++) await new Promise((resolve) => setImmediate(resolve));
  };
  const pass = async (what: string, ok: () => boolean): Promise<number> => {
    const from = time;
    for (let steps = 0; !ok(); steps++) {
      if (steps === 20_000) throw new Error(`waited in vain for ${what}`);
      time += 50;
      t.mock.timers.tick(50);
      await settle();
    }
    return time - from;
  };
  const wait = (ms: number) => ((until) => pass("the time to go by", () => time >= until))(time + ms);
  // As if the process had stood still for so long: the clock is far ahead at once, and then what is
  // late runs, each timer with what follows from it before the next.
  const suspend = async (ms: number): Promise<void> => {
    time += ms;
    for (let late = 0; late < ms; late += 50) {
      t.mock.timers.tick(50);
      await settle();
    }
  };
  return { pass, wait, suspend };
}

/** Keeps idle threads for as long as the test runs. */
export const warm = { idleTimeout: 3_600_000 };

/** Runs fn as one turn, called "turn", and waits until the instance is closed and the runner has stopped. */
export async function runTurn(hooks: Hooks, fn: (turn: Turn) => Promise<void> | void): Promise<Server> {
  const box = new Box({ run: fn });
  const { s, stop } = await start(box, hooks);
  s.assign(on("th", 4, "turn"));
  await box.closed();
  await stop();
  return s;
}

/** A thing that happens once and that others wait for. */
export class Gate {
  opened = false;
  readonly #open = Promise.withResolvers<void>();

  open(): void {
    this.opened = true;
    this.#open.resolve();
  }

  passed(): Promise<void> {
    return this.#open.promise;
  }
}

/** Waits for the end of a signal and throws its reason, as a well-behaved turn does. */
export function untilStopped(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    signal.addEventListener("abort", () => reject(signal.reason));
  });
}

export const done = { turn: "turn", status: "done" };
