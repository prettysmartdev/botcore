// What Go's context gives the Go SDK: work that ends with something else, and a
// reason why it did.

import { readError, toError } from "./errors.js";

/**
 * Calls fn when the signal is aborted, or at once if it is already. The returned function
 * undoes that. It reports false if fn was called already.
 */
export function onAbort(signal: AbortSignal, fn: () => void): () => boolean {
  if (signal.aborted) {
    fn();
    return () => false;
  }
  let called = false;
  const listener = () => {
    called = true;
    fn();
  };
  signal.addEventListener("abort", listener, { once: true });
  return () => {
    signal.removeEventListener("abort", listener);
    return !called;
  };
}

/** A signal that ends when it is told to, or with the first of its parents. */
export class Lifetime {
  readonly #controller = new AbortController();
  readonly #undo: (() => boolean)[] = [];
  readonly signal: AbortSignal = this.#controller.signal;

  constructor(...parents: (AbortSignal | undefined)[]) {
    for (const p of parents) {
      if (p) this.#undo.push(onAbort(p, () => this.end(readable(p.reason))));
      if (this.ended) break;
    }
    if (this.ended) this.#detach();
  }

  get ended(): boolean {
    return this.signal.aborted;
  }

  /** Ends the lifetime. Only the first reason counts. */
  end(reason: unknown): void {
    if (this.ended) return;
    this.#detach();
    this.#controller.abort(reason);
  }

  #detach(): void {
    for (const undo of this.#undo.splice(0)) undo();
  }
}

/**
 * The reason of a signal that somebody else ended. It is the app's own, and its getters can throw. Who
 * listens to a signal reads its reason, the HTTP client too, and there nobody would catch that. So
 * one that can't be read is replaced.
 */
function readable(reason: unknown): unknown {
  try {
    readError(reason);
    return reason;
  } catch {
    return toError(reason);
  }
}

/** Milliseconds on a clock that is never set back. */
export function now(): number {
  return performance.now();
}

/** A moment on two clocks, in milliseconds. */
export interface Moment {
  /** On the one that is never set back and that timers go by. It can stand still while the machine is suspended. */
  readonly up: number;
  /** The time of day. It goes on then, but it can be set. */
  readonly day: number;
}

export function moment(): Moment {
  return { up: now(), day: Date.now() };
}

// A longer timer than this fires at once.
const longestTimer = 2 ** 31 - 1;

/** setTimeout for any length. A very long timer fires early, so check the time. */
export function timer(fn: () => void, ms: number): NodeJS.Timeout {
  return setTimeout(fn, Math.min(Math.max(ms, 0), longestTimer));
}

/** Waits. If the signal ends first, it throws the reason. */
export async function sleep(ms: number, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const undo = onAbort(signal, () => {
      clearTimeout(t);
      reject(signal.reason);
    });
    const t = timer(() => {
      undo();
      resolve();
    }, ms);
  });
}

/** Wakes one waiter. A ring that nobody waits for is kept for the next one. */
export class Bell {
  #rung = false;
  #wake: (() => void) | undefined;

  ring(): void {
    this.#rung = true;
    this.#wake?.();
  }

  /** Waits for a ring, the end of the signal or the time, whichever is first. */
  async wait(signal: AbortSignal, ms: number): Promise<"rung" | "ended" | "due"> {
    if (!this.#rung && !signal.aborted && ms > 0) {
      await new Promise<void>((resolve) => {
        const done = () => {
          clearTimeout(t);
          undo();
          this.#wake = undefined;
          resolve();
        };
        const t = timer(done, ms);
        this.#wake = done;
        const undo = onAbort(signal, done);
      });
    }
    if (signal.aborted) return "ended";
    if (!this.#rung) return "due";
    this.#rung = false;
    return "rung";
  }
}

const minReconnect = 1_000;
const maxReconnect = 5_000;

/**
 * How long a reader waits before it connects again, after failed attempt number `attempt`,
 * counted from 0. It is anywhere between nothing and a limit that doubles from minReconnect up to
 * maxReconnect: when a server stops, all its readers come at once, and have to be spread out from
 * their first attempt on. `random` gives numbers from 0 up to 1. The SDK for Go has the same
 * numbers.
 */
export function readerDelay(attempt: number, random: () => number = Math.random): number {
  return random() * Math.min(minReconnect * 2 ** Math.min(attempt, 16), maxReconnect);
}

/**
 * How long to wait after failed attempt number `attempt`, counted from 0. It
 * doubles from lowest up to highest, and is spread at random so that many callers
 * don't come back at the same moment.
 */
export function backoff(attempt: number, lowest: number, highest: number): number {
  const d = Math.min(lowest * 2 ** Math.min(attempt, 16), highest);
  return d / 2 + (Math.random() * d) / 2;
}

/** Writes milliseconds as the Go SDK does. */
export function duration(ms: number): string {
  if (ms < 1000) return `${ms}ms`;
  const m = Math.floor(ms / 60_000);
  const h = Math.floor(m / 60);
  return `${h ? `${h}h` : ""}${m ? `${m % 60}m` : ""}${(ms % 60_000) / 1000}s`;
}
