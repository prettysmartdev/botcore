import {
  BotcoreError,
  encodeJSON,
  errorText,
  hasCode,
  now,
  onAbort,
  quote,
  Lifetime,
  sleep,
  storableText,
  timer,
  toError,
} from "../core/index.js";
import type { Context, Held, Job, NewEvent } from "../wire/index.js";
import type { TurnRun } from "./turn.js";

// How often a step's text is stored while the step runs.
const flushEvery = 1_000;
// How often what is new goes to live readers before that. The first piece goes at once.
const earlyEvery = 100;
// How long such a piece may take, as a later one is worth more.
const earlyWithin = 500;

// Bounds the last text of a once step, whose result waits for it.
const lastTextFor = 60_000;

/** Ends the last text of a once step. */
export const textLate = new Error("botcore took too long to store the text");

/** What a step's function can add to its step. It is of no use after the function has returned. */
export interface Step {
  readonly key: string;
  /** Ends when the turn has to stop. */
  readonly signal: AbortSignal;
  /** 1 the first time the step runs, and higher on a rerun. */
  readonly attempt: number;
  /**
   * Unique to the step and the same on every rerun. Send it with a request that must not
   * take effect twice.
   */
  readonly idempotencyKey: string;
  /**
   * Whether the work of the step may have broken for a reason that isn't its own: the turn has to
   * stop, or the runner stood still for too long to keep the thread, and every connection broke with
   * that. A function that makes a result of a failure throws the error instead if this is true, so
   * that the work is done again, or its outcome counts as unknown if the step is a `once` step.
   * After the runner stood still it is false all the same if the runtime can't replay, because
   * nothing would run again.
   */
  readonly interrupted: boolean;
  /**
   * Adds an event to the thread's log. It is stored together with the step's result, or
   * not at all. `id` is the runtime's own id for the event and may be empty. If data can't be
   * encoded as JSON, the step fails.
   */
  emit(type: string, id: string, data?: unknown): void;
  /**
   * Saves an opaque value that `open` gets back in `thread.refs`, such as the name of a
   * sandbox. It is stored together with the step's result, or not at all.
   */
  setRef(key: string, value: string): void;
  /**
   * Adds a job for the app's own workers, on a queue that botcore has a bridge for. It is
   * stored together with the step's result, or not at all, and sent after that until the
   * queue accepts it. It can arrive twice, with the same id. `kind` is for queues whose
   * workers go by it, and may be empty. If data can't be encoded as JSON, the step fails.
   */
  send(queue: string, kind: string, data?: unknown): void;
  /**
   * Adds to the text the step produces. It returns at once. The text is stored about once a
   * second, and goes to live readers without that wait, so that they can follow a step while it
   * runs. What a database can't store, a
   * zero character, is replaced by U+FFFD.
   */
  text(chunk: string): void;
}

/** Encodes a job now, so that a later change to data doesn't count. */
export function newJob(queue: string, kind: string, data: unknown): Job {
  try {
    return { queue, kind, data: encodeJSON(data) };
  } catch (err) {
    throw new Error(`encoding a job for queue ${quote(queue)}: ${errorText(toError(err))}`, { cause: err });
  }
}

/** The runner's side of a Step. */
export class StepRun implements Step {
  readonly idempotencyKey: string;
  readonly events: NewEvent[] = [];
  /** Without a prototype, because the runtime names them, and "__proto__" is a name too. */
  readonly refs: Record<string, string> = Object.create(null) as Record<string, string>;
  readonly jobs: Job[] = [];

  readonly #turn: TurnRun;
  #stopped = false;
  #failure: unknown; // the first event or job that couldn't be encoded
  #text = "";
  #sender: { lifetime: Lifetime; done: Promise<void> } | undefined;
  #piece = ""; // taken from #text, and not known to be stored
  #offset = 0; // where #piece starts, in bytes
  #early = 0; // how much of #piece went to live readers

  constructor(
    turn: TurnRun,
    /** Has the span of the step. */
    readonly context: Context,
    readonly key: string,
    readonly attempt: number,
    readonly signal: AbortSignal,
    /** Whether the work must not be done again. */
    readonly once: boolean,
  ) {
    this.#turn = turn;
    this.idempotencyKey = `${turn.id}/${key}`;
  }

  get interrupted(): boolean {
    return this.#turn.signal.aborted || this.#turn.lapsed;
  }

  emit(type: string, id: string, data?: unknown): void {
    // Without types, it is easy to give the data here.
    if (typeof id !== "string") throw new BotcoreError("invalid", `the id of event ${quote(type)} is not a string`);
    if (this.#stopped) return;
    try {
      // Encoded now, so that a later change to data doesn't count.
      this.events.push({ type, id, data: encodeJSON(data) });
    } catch (err) {
      this.#failure ??= new Error(`encoding event ${quote(type)}: ${toError(err).message}`, { cause: err });
    }
  }

  setRef(key: string, value: string): void {
    if (typeof value !== "string") throw new BotcoreError("invalid", `the value of ref ${JSON.stringify(key)} is not a string`);
    if (!this.#stopped) this.refs[key] = value;
  }

  send(queue: string, kind: string, data?: unknown): void {
    if (this.#stopped) return;
    try {
      this.jobs.push(newJob(queue, kind, data));
    } catch (err) {
      this.#failure ??= err;
    }
  }

  text(chunk: string): void {
    if (this.#stopped || chunk === "") return;
    this.#text += chunk;
    if (!this.#sender) {
      const lifetime = new Lifetime(this.#turn.signal);
      this.#sender = { lifetime, done: this.#sendText(lifetime.signal) };
    }
  }

  async #sendText(signal: AbortSignal): Promise<void> {
    let stored = now();
    for (;;) {
      if (now() - stored < flushEvery) {
        await this.#sendEarly(signal);
      } else {
        stored = now();
        try {
          await this.flush(signal, false);
        } catch (err) {
          // It is sent again next time, or before the commit.
          if (!signal.aborted) this.#turn.log.warn("sending text failed", { step: this.key, error: err });
        }
      }
      try {
        await sleep(earlyEvery, signal);
      } catch {
        return;
      }
    }
  }

  /** Sends what is new to live readers. If that fails, they get it when it is stored. */
  async #sendEarly(signal: AbortSignal): Promise<void> {
    this.#piece += this.#takeText(false);
    if (this.#early >= this.#piece.length) return;
    const offset = this.#offset + Buffer.byteLength(this.#piece.slice(0, this.#early));
    const text = this.#piece.slice(this.#early);
    this.#early = this.#piece.length;
    const within = AbortSignal.any([signal, AbortSignal.timeout(earlyWithin)]);
    // A lost lease shows in the next call that counts.
    await this.#turn.early(this.context, within, this.key, offset, text).catch(() => {});
  }

  /**
   * Ends the sending of text in the background and closes the step to further
   * additions.
   */
  async stop(): Promise<void> {
    this.#stopped = true;
    this.#sender?.lifetime.end(new Error("the step is over"));
    await this.#sender?.done;
  }

  /**
   * Stores the text collected so far. After an error it sends the same piece again, with what came
   * since: botcore leaves out what it has stored. all says that this is the last of it. Only one call
   * runs at a time: the sender's, or after stop the turn's.
   */
  async flush(signal: AbortSignal, all: boolean): Promise<void> {
    this.#piece += this.#takeText(all);
    if (!this.#piece) return;
    const send = (calls: Held) => calls.streamText(signal, this.#turn.id, this.key, this.#offset, this.#piece, all && this.once);
    // Before the end, the piece is sent again, and only the last try counts.
    await this.#turn.call(this.context, send, all);
    this.#offset += Buffer.byteLength(this.#piece);
    this.#piece = "";
    this.#early = 0;
  }

  /**
   * Stores the last of the text. For a once step it gives a passing fault some time, but not for
   * ever, as the result counts for more. If the turn has to stop, the time is short: the runner may be
   * about to end, and the result has to be stored before that.
   */
  async flushLast(): Promise<void> {
    const { owned, rush } = this.#turn.hold;
    if (!this.once) return this.flush(owned.signal, true);
    const lifetime = new Lifetime(owned.signal);
    const late = () => lifetime.end(textLate);
    const timers = [timer(late, lastTextFor)];
    const undo = onAbort(this.#turn.signal, () => void timers.push(timer(late, rush)));
    try {
      await this.flush(lifetime.signal, true);
    } finally {
      undo();
      timers.forEach(clearTimeout);
      lifetime.end(undefined);
    }
  }

  /**
   * Removes and returns the collected text. Unless all is set, it leaves half of a
   * character at the end, because a piece has to be valid text by itself.
   */
  #takeText(all: boolean): string {
    const half = !all && /[\uD800-\uDBFF]$/.test(this.#text);
    const end = this.#text.length - (half ? 1 : 0);
    const piece = storableText(this.#text.slice(0, end));
    this.#text = this.#text.slice(end);
    return piece;
  }

  /** Turns the step's result into JSON, and reports an event or job that couldn't be. */
  encode(value: unknown): string {
    if (this.#failure) throw this.#failure;
    try {
      return encodeJSON(value);
    } catch (err) {
      if (!hasCode(err, "invalid")) throw err;
      const message = (err as Error).message;
      throw new BotcoreError("invalid", `encoding the result of step ${quote(this.key)}: ${message}`, "", { cause: err });
    }
  }
}
