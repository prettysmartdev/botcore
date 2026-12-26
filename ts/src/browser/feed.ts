import { decodeJSON, readerDelay, Lifetime, sleep, Texts, timer } from "../core/index.js";
import type { EarlyText, Event as LogEvent, StepText } from "../core/index.js";
import { parse } from "./sse.js";

/** One entry in a thread's append-only log. */
export type Event = Omit<LogEvent, "json">;

/**
 * One thing that a feed says.
 *
 * - `event`: a stored event. It comes once, and the events of a thread come in the order of their
 *   `seq`. If it changed the text of a step, `text` is that text.
 * - `text`: the text of a step has changed, before that is stored. It is the whole text so far, and
 *   empty if the step starts over.
 * - `checkpoint`: nothing new. `live` says that everything that was stored so far has come.
 * - `reload`: what the page has may be wrong, because the store lost data or was moved, or because
 *   the user's login now has another scope, for a feed that covers all of it. Drop it,
 *   and read the threads again with {@link readEvents} and {@link Feed.add}. The feed goes on by
 *   itself.
 *
 * `cursor` is the place after the update. Keep the last one, to go on from there after the page
 * was loaded anew.
 */
export type Update =
  | { type: "event"; cursor: string; event: Event; text: StepText | undefined }
  | { type: "text"; cursor: string; text: StepText }
  | { type: "checkpoint"; cursor: string; live: boolean }
  | { type: "reload"; cursor: string };

export interface RequestOptions {
  /** Ends the reading. The loop, or the call, then throws its reason. */
  signal?: AbortSignal | undefined;
  /** Makes the requests, for example to add what the app's own login needs. The default is the browser's. */
  fetch?: ((url: string, init: RequestInit) => Promise<Response>) | undefined;
}

/**
 * What a feed does right now, so that a page can say so.
 *
 * - `connecting`: it asks for the first time.
 * - `open`: it has a connection.
 * - `reconnecting`: the connection broke, or there was none, and the feed waits or tries again.
 *   `attempt` is 1 for the first try after a connection and counts up until something comes, and
 *   `error` is what happened last: a {@link RequestError} if the backend answered, for example with
 *   the status 500. A BFF closes each stream after some minutes, which looks like this for a
 *   moment too.
 * - `closed`: it has ended. `error` is there if the backend refused it, or if it sent something that
 *   can't be read, and not if the page ended it.
 */
export type FeedState =
  | { state: "connecting" }
  | { state: "open" }
  | { state: "reconnecting"; attempt: number; error: unknown }
  | { state: "closed"; error?: unknown };

export interface FeedOptions extends RequestOptions {
  /** Called with each new state while the feed is read. What it throws ends the feed. */
  onState?: ((state: FeedState) => void) | undefined;
  /** The cursor to go on after, from an earlier feed. */
  cursor?: string | undefined;
  /** Where to start without a cursor: with what is stored from "now" on, the default, or with the first event of every thread. */
  start?: "now" | "beginning" | undefined;
}

/** The app's backend refused a request, or ended a feed for good. */
export class RequestError extends Error {
  override readonly name = "RequestError";

  constructor(
    /** The code of botcore's error, such as "not_found" or "denied". It is empty if the answer had none. */
    readonly code: string,
    message: string,
    /**
     * The HTTP status. For an open feed that the backend ended, it is the one that a request would
     * get, so 401 says that there is no login, also if it ended while the feed was open.
     */
    readonly status: number,
    /** How long the backend asks to wait at least before the next try, in milliseconds. 0 if it doesn't say. */
    readonly retryAfter = 0,
  ) {
    super(message);
  }

  /**
   * Whether the same request can work later without a change. A feed and {@link readEvents} then try
   * again by themselves, for a status of 408, 429 or 5xx. After any other, a retry fails the same way.
   */
  get retryable(): boolean {
    return this.status === 408 || this.status === 429 || this.status >= 500;
  }
}

/** Carries the reason out of the reading of a stream that the backend ended. */
class EndOfFeed extends Error {
  constructor(readonly why: RequestError) {
    super(why.message, { cause: why });
  }
}

// The BFF sends a heartbeat every 15 seconds.
const silenceLimit = 45_000;
// A backend can't make a page wait for longer than that.
const maxRetryAfter = 60_000;

/**
 * Reads the events of a BFF. When the connection breaks, it connects again and goes on where it
 * was, for as long as it takes, without gaps or repeats. It waits a random time before each try, and
 * longer after each one that fails. It ends with a {@link RequestError} when the backend refuses it
 * in a way that no retry heals, such as with the status 401, 403 or 404. `onState` and `state` say
 * how it goes, for a page that shows "reconnecting".
 *
 * ```ts
 * const feed = new Feed(`/botcore/events?thread=${thread}`, { start: "beginning" });
 * for await (const update of feed) {
 *   if (update.type === "reload") clear();
 *   if (update.type === "event") show(update.event);
 *   if (update.type === "event" || update.type === "text") showText(update.text);
 * }
 * ```
 */
export class Feed implements AsyncIterable<Update> {
  readonly #url: string;
  readonly #options: FeedOptions;
  readonly #texts = new Texts();
  /** The number of the last event of each thread. */
  readonly #seen = new Map<string, number>();
  #cursor: string;
  #state: FeedState = { state: "connecting" };

  constructor(url: string, options: FeedOptions = {}) {
    this.#url = url;
    this.#options = options;
    this.#cursor = options.cursor ?? "";
  }

  /** The place after the last update, or empty if there is none yet. */
  get cursor(): string {
    return this.#cursor;
  }

  /** What the feed does right now. Before it is read, it is `connecting`. */
  get state(): FeedState {
    return this.#state;
  }

  #enter(state: FeedState): void {
    this.#state = state;
    this.#options.onState?.(state);
  }

  /**
   * Takes events that the page has read itself with {@link readEvents}, from the start of a
   * thread. It returns the updates that they are, and leaves them out of the feed. So a page that
   * was loaded anew reads the log of its threads, adds that, and follows the feed from the cursor
   * it had kept. After a `reload` it does the same, before it asks the feed for more.
   */
  add(events: Event[]): Update[] {
    return events.flatMap((event) => this.#event(event) ?? []);
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<Update, never> {
    let end: FeedState = { state: "closed" };
    try {
      return yield* this.#follow();
    } catch (error) {
      if (!this.#options.signal?.aborted) end = { state: "closed", error };
      throw error;
    } finally {
      this.#enter(end); // also if the page leaves its loop
    }
  }

  async *#follow(): AsyncGenerator<Update, never> {
    const { signal, start } = this.#options;
    this.#enter({ state: "connecting" });
    let tries = 0; // since something came
    let ends = 0; // how often the backend ended the feed for now, since the last event
    for (let attempt = 0; ; attempt++) {
      const lifetime = new Lifetime(signal);
      let silence: ReturnType<typeof timer> | undefined;
      // Only the time that the feed waits counts, and not what the page takes.
      const waiting = (now: boolean) => {
        clearTimeout(silence);
        if (now) silence = timer(() => lifetime.end(new Error("the feed went silent")), silenceLimit);
      };
      let reading = false;
      let failed: unknown;
      try {
        const url = start && !this.#cursor ? withQuery(this.#url, `start=${start}`) : this.#url;
        const headers: Record<string, string> = this.#cursor ? { "Last-Event-ID": this.#cursor } : {};
        waiting(true);
        const response = await send(url, "text/event-stream", { ...this.#options, signal: lifetime.signal }, headers);
        reading = true;
        this.#enter({ state: "open" });
        reading = false;
        for await (const { name, data, id } of parse(response.body!, waiting)) {
          reading = true;
          if (id !== undefined) this.#cursor = id;
          const update = this.#read(name, data);
          reading = false;
          attempt = -1;
          tries = 0;
          if (update?.type === "event") ends = 0;
          if (update) yield update;
        }
        failed = new Error("the connection ended");
      } catch (err) {
        if (signal?.aborted) throw signal.reason;
        // An event that can't be read, or a refusal for good, would only come again. What the
        // page's own function throws isn't the connection's fault.
        const ended = err instanceof EndOfFeed;
        if (ended ? !err.why.retryable : reading || (err instanceof RequestError && !err.retryable)) throw ended ? err.why : err;
        failed = ended ? err.why : err;
        // It may end each time right after it began, and has to wait longer each time.
        if (ended) attempt = ends++;
      } finally {
        waiting(false);
        lifetime.end(undefined);
      }
      this.#enter({ state: "reconnecting", attempt: ++tries, error: failed });
      await sleep(delay(Math.max(attempt, 0), failed), signal ?? never);
    }
  }

  #read(name: string, data: string): Update | undefined {
    switch (name) {
      case "event":
      case "void":
        return this.#event(toEvent(decodeJSON(data) as EventJSON));
      case "text": {
        const { step_key: stepKey, ...rest } = JSON.parse(data) as Omit<EarlyText, "stepKey"> & { step_key: string };
        const text = this.#texts.addEarly({ ...rest, stepKey });
        return text && { type: "text", cursor: this.#cursor, text };
      }
      case "checkpoint":
        return { type: "checkpoint", cursor: this.#cursor, live: (JSON.parse(data) as { live: boolean }).live };
      case "reload":
        this.#texts.clear();
        this.#seen.clear();
        return { type: "reload", cursor: this.#cursor };
      case "end": {
        const end = JSON.parse(data) as { code: string; message: string; status?: number; retry_after?: number };
        throw new EndOfFeed(new RequestError(end.code, end.message, end.status ?? 200, (end.retry_after ?? 0) * 1_000));
      }
      default:
        return undefined; // from a newer BFF
    }
  }

  #event(event: Event): Update | undefined {
    if (event.seq <= (this.#seen.get(event.thread) ?? 0)) return undefined;
    this.#seen.set(event.thread, event.seq);
    return { type: "event", cursor: this.#cursor, event, text: this.#texts.addEvent(event) };
  }
}

/**
 * Reads the log of a thread from a BFF, such as "/botcore/threads/ID/events". It gives what comes
 * after the number `after`, or everything. When the connection breaks, it tries again.
 */
export async function readEvents(url: string, { after = 0, ...options }: RequestOptions & { after?: number } = {}): Promise<Event[]> {
  const events: Event[] = [];
  for (let attempt = 0; ; ) {
    let body: string;
    try {
      body = await (await send(withQuery(url, `after=${after}`), "application/json", options)).text();
    } catch (err) {
      if (options.signal?.aborted) throw options.signal.reason;
      if (err instanceof RequestError && !err.retryable) throw err;
      await sleep(delay(attempt++, err), options.signal ?? never);
      continue;
    }
    attempt = 0;
    const page = decodeJSON(body) as { events: EventJSON[]; last_seq: number };
    events.push(...page.events.map(toEvent));
    const last = events.at(-1)?.seq ?? page.last_seq;
    if (page.events.length === 0 || last >= page.last_seq) return events;
    after = last;
  }
}

const never = new AbortController().signal;

const withQuery = (url: string, query: string) => `${url}${url.includes("?") ? "&" : "?"}${query}`;

/** How long to wait after a failure: a random time, after what the backend asks for. */
const delay = (attempt: number, err: unknown) =>
  (err instanceof RequestError ? Math.min(err.retryAfter, maxRetryAfter) : 0) + readerDelay(attempt);

/** Makes a request, and throws unless the answer is good and of the type that is wanted. */
async function send(url: string, type: string, options: RequestOptions, more: Record<string, string> = {}): Promise<Response> {
  const { signal, fetch = globalThis.fetch.bind(globalThis) } = options;
  const init = { headers: { Accept: type, ...more }, cache: "no-store", signal: signal ?? null };
  const response = await fetch(url, init);
  // After a redirect to a page for logging in, the status is good and the answer isn't.
  if (response.ok && response.headers.get("Content-Type")?.startsWith(type)) return response;
  let problem: { code?: string; message?: string } | undefined;
  try {
    ({ error: problem } = JSON.parse(await response.text()) as { error?: { code?: string; message?: string } });
  } catch {
    // It is from something in between, such as a proxy.
  }
  const message = problem?.message ?? `the backend answered with the status ${response.status}, and not with ${type}`;
  // It can also be a date, which counts as none.
  const later = /^\d+$/.exec(response.headers.get("Retry-After") ?? "");
  throw new RequestError(problem?.code ?? "", message, response.status, later ? Number(later[0]) * 1_000 : 0);
}

/** A stored event as the BFF writes it. */
interface EventJSON {
  thread: string;
  seq: number;
  turn?: string;
  step_key?: string;
  type: string;
  id?: string;
  data?: unknown;
  time: string;
}

function toEvent({ thread, seq, turn = "", step_key = "", type, id = "", data, time }: EventJSON): Event {
  return { thread, seq, turn, stepKey: step_key, type, id, data, time: new Date(time) };
}
