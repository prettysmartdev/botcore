import type { Grant } from "../client/index.js";
import { onAbort, Lifetime, sleep, timer } from "../core/index.js";
import type { Logger } from "../core/index.js";

/**
 * How long the app's login function has for a check of an open stream, in milliseconds. With a
 * shorter interval it has only that long. The BFF for Go has the same limits.
 */
const loginTimeout = 10_000;
/** How many checks in a row may fail before the stream ends. */
const loginFailures = 3;

/** What a login allows: a grant, and whose it is. */
export interface Login extends Grant {
  /**
   * Whose login it is, for example the id of the session or of the user, for `closeStreams`. It is
   * only compared, and has to stay the same for as long as the login does. An empty one is none.
   */
  key?: string | undefined;
}

/**
 * Why the BFF ends a stream that could go on.
 *
 * - `closed` says nothing to the browser, which comes back and logs in again.
 * - `moved` is `closed` for a stream that covers the scope of a grant that now has another one.
 *   The browser is told to read its threads again.
 */
export type Ending = "closed" | "moved" | "loggedOut";

/** A stream, from before its login is known until it is over. */
export class OpenStream {
  readonly #over = new AbortController();
  /** Aborted when the BFF ends the stream. */
  readonly over: AbortSignal = this.#over.signal;
  ending: Ending | undefined;
  key: string | undefined;
  /** Whether it counts among those of its key. */
  counted = false;
  /** Keys that were closed while this one's wasn't known. */
  readonly missed = new Set<string>();

  end(why: Ending): void {
    if (this.ending) return;
    this.ending = why;
    this.#over.abort();
  }
}

export class OpenStreams {
  readonly #all = new Set<OpenStream>();
  /** How many of the streams have a key. */
  readonly #perKey = new Map<string, number>();

  /** Below 0, a login can have any number of streams. */
  constructor(readonly mostPerKey: number) {}

  open(): OpenStream {
    const stream = new OpenStream();
    this.#all.add(stream);
    return stream;
  }

  /** Says whose stream it is. A login that was closed since `open` can have been read before the app ended it. It is false if the login has all the streams that it can have. */
  name(stream: OpenStream, key = ""): boolean {
    if (key && this.mostPerKey > 0) {
      const open = this.#perKey.get(key) ?? 0;
      if (open >= this.mostPerKey) return false;
      this.#perKey.set(key, open + 1);
      stream.counted = true;
    }
    stream.key = key;
    if (stream.missed.has(key)) stream.end("closed");
    return true;
  }

  forget(stream: OpenStream): void {
    this.#all.delete(stream);
    if (!stream.counted) return;
    stream.counted = false;
    const left = this.#perKey.get(stream.key!)! - 1;
    if (left > 0) this.#perKey.set(stream.key!, left);
    else this.#perKey.delete(stream.key!);
  }

  close(key: string): void {
    if (!key) return;
    for (const stream of this.#all) {
      if (stream.key === undefined) stream.missed.add(key);
      else if (stream.key === key) stream.end("closed");
    }
  }
}

export interface Watch {
  /** Asks the app for the login again. It is undefined if there is none any more. */
  ask(signal: AbortSignal): Promise<Login | undefined>;
  /** The login that the stream was opened with. */
  was: Login;
  /** Whether the stream covers the scope of the grant. */
  whole: boolean;
  /** Milliseconds between two checks. */
  every: number;
  log: Logger;
}

/**
 * Asks for the login of an open stream again and again until the signal ends, and ends the stream
 * when it isn't the same any more.
 */
export async function watch(stream: OpenStream, signal: AbortSignal, { ask, was, whole, every, log }: Watch): Promise<void> {
  if (every <= 0) return;
  const wait = (ms: number) => {
    const waited = sleep(ms, signal);
    waited.catch(() => {}); // it can end while nobody waits for it
    return waited;
  };
  let busy = false;
  const again = async (): Promise<Login | undefined> => {
    // A function that takes no notice of its signal goes on, and there is no second one beside it.
    if (busy) throw new Error("bff: the login function is still busy with an earlier check");
    const lifetime = new Lifetime(signal);
    const limit = timer(() => lifetime.end(new Error("bff: the login function took too long")), Math.min(loginTimeout, every));
    try {
      return await new Promise((resolve, reject) => {
        onAbort(lifetime.signal, () => reject(lifetime.signal.reason));
        busy = true;
        ask(lifetime.signal).finally(() => (busy = false)).then(resolve, reject);
      });
    } finally {
      clearTimeout(limit);
      lifetime.end(undefined);
    }
  };
  // Streams that began together, such as after a restart, are spread this way.
  let next = wait(Math.random() * every);
  for (let failed = 0; ; ) {
    try {
      await next;
    } catch {
      return; // the stream is over
    }
    if (stream.ending) return;
    next = wait(every);
    let now: Login | undefined;
    try {
      now = await again();
    } catch (error) {
      if (signal.aborted) return;
      failed++;
      log.warn("the login of an open stream can't be checked", { error, failures: failed });
      if (failed === loginFailures) stream.end("closed");
      continue;
    }
    failed = 0;
    if (!now) stream.end("loggedOut");
    else if (whole && !sameList(now.scope, was.scope)) stream.end("moved");
    else if (!sameGrant(now, was) || (now.key ?? "") !== (was.key ?? "")) stream.end("closed");
  }
}

/** Compares what the grants allow. The order of the verbs doesn't count, and neither does one that is there twice. */
function sameGrant(a: Grant, b: Grant): boolean {
  const verbs = (g: Grant) => [...new Set(g.verbs)].sort();
  return sameList(a.scope, b.scope) && sameList(verbs(a), verbs(b));
}

const sameList = (a: readonly string[], b: readonly string[]) => a.length === b.length && a.every((v, i) => v === b[i]);
