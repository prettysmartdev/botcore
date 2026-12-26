import { BotcoreError, encodeJSON } from "../core/index.js";
import type { ConnectedRunner, Event, Grant, Message, NameFilter, Runtime, Selector, Tenant, ThreadFilter, ThreadSummary, TurnSummary } from "../core/index.js";
import { active, Conn } from "../wire/index.js";
import type { Attrs, CallSpan, MeterProvider, TracerProvider } from "../wire/index.js";
import { never, Subscription } from "./subscribe.js";
import type { SubscribeOptions } from "./subscribe.js";

/** Which botcore to talk to, and as whom. */
export interface Config {
  /** botcore's base URL, such as "http://localhost:8080". */
  url: string;
  /** A service token, or an admin token. */
  token: string;
  /**
   * Narrows what the token allows, for every call. Without it, the token's own grant applies.
   * See {@link Client.withGrant}.
   */
  grant?: Grant | undefined;
  /**
   * Makes the client's spans. The default is the global one of OpenTelemetry, which records nothing
   * until the program sets another.
   *
   * Each call is a short span, such as "client.submit", below the one that is active. botcore gets to
   * know it, so a turn is in the trace of the code that submitted it. That works without a provider
   * too: then botcore gets the active span itself. Which one is active is up to the context manager
   * that the program has set, as the SDK of OpenTelemetry for Node does. No input or text of an error
   * is in the client's spans. aspec/devops/operations.md in the repository lists them all.
   *
   * A provider that throws is as if there were none. One that blocks holds up the whole process, so
   * use one that sends in batches.
   */
  tracerProvider?: TracerProvider | undefined;
  /** Makes the client's metrics. The default is the global one of OpenTelemetry. */
  meterProvider?: MeterProvider | undefined;
}

export interface CallOptions {
  /**
   * Gives the call up when it ends. The call then throws its reason. botcore isn't told of a
   * timeout beforehand, so the call may have taken effect.
   */
  signal?: AbortSignal | undefined;
}

/** Which part of a list to read. By default, the first page. */
export interface PageOptions extends CallOptions {
  /** The most that the page may have. botcore gives 100 by default, and 500 at most. For turns it is 20 and 100. */
  limit?: number | undefined;
  /** The `next` of the page before. */
  page?: string | undefined;
}

/** A part of a list of threads. */
export interface ThreadPage {
  threads: ThreadSummary[];
  /**
   * What to read the next page with. It is empty on the last page, and only there: a page can have
   * few threads or none although more follow.
   */
  next: string;
}

/** A part of the list of runners. */
export interface RunnerPage {
  runners: ConnectedRunner[];
  /** What to read the next page with. Empty on the last page. */
  next: string;
}

/** A part of the list of a thread's turns. */
export interface TurnPage {
  turns: TurnSummary[];
  /** What to read the next page with. Empty on the last page. */
  next: string;
}

/** A part of the list of tenants. */
export interface TenantPage {
  tenants: Tenant[];
  /** What to read the next page with. Empty on the last page. */
  next: string;
}

/** A part of the list of runtimes. */
export interface RuntimePage {
  runtimes: Runtime[];
  /** What to read the next page with. Empty on the last page. */
  next: string;
}

/** A thread to create, with a runtime or a bot. */
export type NewThread = {
  /** The path of tenancy tiers. The first is the tenant. */
  scope: string[];
  labels?: Record<string, string> | undefined;
} & (
  | {
      /** The runtime that runs the thread. */
      runtime: string;
      bot?: undefined;
    }
  | {
      /**
       * The bot the thread belongs to, which says what its runtime is. The thread keeps the
       * bot's newest version, also when the bot changes.
       */
      bot: string;
      runtime?: undefined;
    }
);

/** The input for one turn. */
export interface Input {
  /** Short for one message from the user. If there are messages too, it comes after them. */
  text?: string | undefined;
  messages?: Message[] | undefined;
  /**
   * Makes the submit safe to repeat: a second one with the same key adds nothing and returns the
   * first one's turn. If the first was not stored, the repeat comes after what was submitted
   * meanwhile.
   */
  key?: string | undefined;
  /**
   * What happens if a turn is running. "queue", the default, makes the input a new turn, which
   * runs after the ones before it. "steer" gives it to the running turn, which reads it before
   * its next model call. If no turn is running, or its runtime can't steer, that is the same as
   * "queue".
   */
  mode?: "queue" | "steer" | undefined;
}

/** A turn in the queue, or the running turn that was steered. */
export interface Submitted {
  turn: string;
  /**
   * False if the key had been used, so nothing was added. That can have been this same call, if
   * its first try got through and the connection broke before the answer.
   */
  created: boolean;
  /**
   * The input went to the turn while it was running. If that turn ends without reading it, the
   * input becomes a new turn.
   */
  steered: boolean;
}

/** What became of an answer. */
export interface Answered {
  /** The turn gets the answer. */
  accepted: boolean;
  /**
   * Why it wasn't accepted. Missing if it was, or if botcore gives a reason that this version
   * doesn't know.
   *
   * - `answered`: the question had an answer. The first one stands.
   * - `expired`: nobody answered in time, and the turn went on without. The log has a
   *   "question.expired" event.
   * - `turn_ended`: the turn that asked has ended.
   */
  refusal?: "answered" | "expired" | "turn_ended";
}

/** Part of a thread's log. */
export interface Page {
  events: Event[];
  /** Where the log ended when the page was read. There is more to read if the last event's seq is below it. */
  lastSeq: number;
}

/**
 * One version of a shared definition that threads can start from. Every change is a new
 * version, and a thread keeps the one it started with.
 */
export interface Bot {
  name: string;
  version: number;
  /** The runtime that runs the bot's threads. */
  runtime: string;
  /** What its threads start with. A thread's own refs win over them. Only an administrator is told them. */
  refs: Record<string, string>;
}

/**
 * Makes calls to botcore. It doesn't connect until the first one.
 *
 * What botcore refuses is a {@link BotcoreError}, which {@link hasCode} tests for. After a
 * connection error, and while botcore is `unavailable`, a call is tried again for a few seconds if repeating it does no harm.
 * `create`, `submit` without a key, `answer` and `delete` are tried once: if one of them fails
 * with `unavailable` or with a connection error, which {@link isUnreachable} tests for, botcore may
 * or may not have handled it. {@link isRetryable} says whether trying again later can help.
 */
export class Client {
  readonly #conn: Conn;

  constructor(config: Config);
  constructor(config: Config | Conn) {
    this.#conn = config instanceof Conn ? config : new Conn(config);
  }

  /**
   * Returns a client that makes its calls under a grant, such as the one that an app builds from
   * a user's login. It is cheap enough to make one for each request: it shares the connections
   * of this one.
   *
   * The grant must lie within what the token allows. If it asks for more, every call fails with
   * `denied`. A call without the verb it needs fails the same way, and so does `create` outside
   * of the grant's scope. For every other call, a thread outside of it is `not_found`, as if it
   * weren't there.
   *
   * The grant replaces one that this client has and isn't compared with it, so don't give a
   * client to code that you don't trust.
   */
  withGrant(grant: Grant): Client {
    return new Client(this.#conn.withGrant(grant) as unknown as Config);
  }

  /** Closes the connections, also those of the clients that `withGrant` made. Calls that are still open fail. */
  close(): void {
    this.#conn.close();
  }

  /**
   * Makes a call in a span of its own. done says more about it, once botcore has answered.
   */
  async #call<T>(name: CallSpan, about: Attrs, signal: AbortSignal, fn: (conn: Conn) => Promise<T>, done?: (answer: T) => Attrs): Promise<T> {
    const span = this.#conn.telemetry.call(active(), name, about);
    let answer: T;
    try {
      answer = await fn(this.#conn.under(span.context));
    } catch (err) {
      span.failCall(signal, err);
      throw err;
    }
    if (done) span.set(done(answer));
    span.endCall();
    return answer;
  }

  /** Makes a thread and returns its id. */
  create({ scope, labels = {}, runtime = "", bot = "" }: NewThread, { signal = never }: CallOptions = {}): Promise<string> {
    return this.#call("client.create", {}, signal, (conn) => conn.createThread(signal, { scope, labels, runtime, bot }), (thread) => ({ thread }));
  }

  /**
   * Sends input to a thread and doesn't wait for the turn to run. A string is one message from the
   * user.
   *
   * While other writes have the thread, it waits for its place in the queue: about 10 seconds
   * at most without a key, and with one 5 to 7.5 over several tries. After that it fails with
   * `unavailable`. Repeat it with the same key then: the input is never stored twice.
   *
   * A repeat takes a new place in the order, also one that the SDK makes by itself, and comes after
   * what was submitted to the thread meanwhile. If the order matters, wait for each `submit` to
   * succeed before the next.
   */
  async submit(thread: string, input: string | Input, { signal = never }: CallOptions = {}): Promise<Submitted> {
    const { text = "", messages = [], key = "", mode = "queue" } = typeof input === "string" ? { text: input } : input;
    if (mode !== "queue" && mode !== "steer") throw new BotcoreError("invalid", `there is no submit mode ${JSON.stringify(mode)}`);
    const request = { thread, input: text ? [...messages, { role: "user", text }] : messages, key, steer: mode === "steer" };
    return this.#call("client.submit", { thread, mode }, signal, (conn) => conn.submit(signal, request), ({ turn, created, steered }) => ({
      turn, outcome: !created ? "repeated" : steered ? "steered" : "queued",
    }));
  }

  /**
   * Answers a question that a turn asked. `key` is the one in the "question" event, and the
   * answer is sent as JSON. botcore doesn't take an answer that nobody would read. That is no
   * error: see what it returns.
   */
  async answer(thread: string, turn: string, key: string, answer: unknown, { signal = never }: CallOptions = {}): Promise<Answered> {
    const json = encodeJSON(answer);
    return this.#call("client.answer", { thread, turn }, signal, (conn) => conn.answer(signal, thread, turn, key, json), ({ accepted, refusal = "" }) => ({
      outcome: accepted ? "accepted" : refusal,
    }));
  }

  /** Cancels one turn. */
  cancelTurn(turn: string, { signal = never }: CallOptions = {}): Promise<void> {
    return this.#call("client.cancel", { turn }, signal, (conn) => conn.cancel(signal, "turnId", turn));
  }

  /** Cancels every unfinished turn of a thread. */
  cancelThread(thread: string, { signal = never }: CallOptions = {}): Promise<void> {
    return this.#call("client.cancel", { thread }, signal, (conn) => conn.cancel(signal, "threadId", thread));
  }

  /** Cancels every unfinished turn of a thread and of all threads below it. */
  cancelTree(root: string, { signal = never }: CallOptions = {}): Promise<void> {
    return this.#call("client.cancel", { thread: root }, signal, (conn) => conn.cancel(signal, "treeId", root));
  }

  /** Deletes a thread with its log. It fails with `has_children` if the thread has children: use `deleteTree` for those. */
  delete(thread: string, { signal = never }: CallOptions = {}): Promise<void> {
    return this.#call("client.delete", { thread }, signal, (conn) => conn.delete(signal, thread, false));
  }

  /** Deletes a thread and every thread below it. */
  deleteTree(root: string, { signal = never }: CallOptions = {}): Promise<void> {
    return this.#call("client.delete", { thread: root }, signal, (conn) => conn.delete(signal, root, true));
  }

  /**
   * Reads up to `limit` events that come after the number `after`. Without them, it reads from
   * the start, and as many as botcore gives by default.
   */
  events(thread: string, { after = 0, limit = 0, signal = never }: CallOptions & { after?: number; limit?: number } = {}): Promise<Page> {
    return this.#call("client.events", { thread }, signal, (conn) => conn.listEvents(signal, thread, after, limit));
  }

  /**
   * Follows the threads that a selector covers. It doesn't connect until it is iterated.
   *
   * ```ts
   * const texts = new Texts();
   * const following = client.subscribe({ under: ["acme", "eng"] }, { cursor: await load() });
   * for await (const update of following) {
   *   const step = texts.add(update);
   *   if (step) show(step.text);
   *   if (update.type === "event") await store(update.event, update.cursor);
   * }
   * ```
   */
  subscribe(selector: Selector, options: SubscribeOptions = {}): Subscription {
    return new Subscription(this.#conn, selector, options);
  }

  /**
   * Stores a new version of a bot, and makes the bot if there is none by that name. If the newest
   * version has the same runtime and refs, nothing is stored, `created` is false and that version
   * is returned. So a service can call it each time it starts. It takes an admin token. Refs are
   * opaque to botcore, and a value is at most 4 KB.
   *
   * `created` can also be false if this same call stored the version, when its first try got
   * through and the connection broke before the answer.
   */
  putBot(
    { name, runtime, refs = {} }: { name: string; runtime: string; refs?: Record<string, string> },
    { signal = never }: CallOptions = {},
  ): Promise<{ bot: Bot; created: boolean }> {
    return this.#call("client.put_bot", {}, signal, (conn) => conn.putBot(signal, { name, runtime, refs }));
  }

  /** Reads one version of a bot, or the newest. */
  getBot(name: string, { version = 0, signal = never }: CallOptions & { version?: number } = {}): Promise<Bot> {
    return this.#call("client.get_bot", {}, signal, (conn) => conn.getBot(signal, name, version));
  }

  /**
   * Reads a page of the threads that fit the filter. It needs the verb "read". The order is up to
   * botcore and stays the same from page to page: a thread that is there and fits all the time is
   * listed once. {@link Client.allThreads} goes through all pages.
   */
  listThreads(filter: ThreadFilter = {}, { limit = 0, page = "", signal = never }: PageOptions = {}): Promise<ThreadPage> {
    return this.#call("client.list_threads", {}, signal, (conn) => conn.listThreads(signal, filter, limit, page));
  }

  /** Goes through all threads that fit the filter, and reads a page whenever it needs one. */
  allThreads(filter: ThreadFilter = {}, { signal }: CallOptions = {}): AsyncGenerator<ThreadSummary, void> {
    return all(async (page) => {
      const { threads, next } = await this.listThreads(filter, { page, signal });
      return { found: threads, next };
    });
  }

  /**
   * Reads a page of the runners that are connected to any instance. It takes an admin token and no
   * grant. A runner is in the list a moment after it connects and gone a moment after it leaves. If
   * its instance died, it stays for up to 30 seconds. {@link Client.allRunners} goes through all
   * pages.
   */
  listRunners({ limit = 0, page = "", signal = never }: PageOptions = {}): Promise<RunnerPage> {
    return this.#call("client.list_runners", {}, signal, (conn) => conn.listRunners(signal, limit, page));
  }

  /** Goes through all runners, and reads a page whenever it needs one. */
  allRunners({ signal }: CallOptions = {}): AsyncGenerator<ConnectedRunner, void> {
    return all(async (page) => {
      const { runners, next } = await this.listRunners({ page, signal });
      return { found: runners, next };
    });
  }

  /**
   * Reads a page of a thread's turns, the newest first, with their steps. It needs the verb "read".
   * botcore gives 20 turns by default and 100 at most, each with up to 100 steps.
   * {@link Client.allTurns} goes through all of both.
   */
  listTurns(thread: string, { limit = 0, page = "", signal = never }: PageOptions = {}): Promise<TurnPage> {
    return this.#call("client.list_turns", { thread }, signal, (conn) => conn.listTurns(signal, thread, limit, page));
  }

  /**
   * Goes through all turns of a thread, the newest first, each with all of its steps, and reads a
   * page whenever it needs one.
   */
  async *allTurns(thread: string, { signal }: CallOptions = {}): AsyncGenerator<TurnSummary, void> {
    const read = (page: string) => this.listTurns(thread, { page, signal });
    for await (const turn of all(async (page) => {
      const { turns, next } = await read(page);
      return { found: turns, next };
    })) {
      const seen = new Pages();
      while (turn.moreSteps) {
        seen.add(turn.moreSteps);
        const [more] = (await read(turn.moreSteps)).turns;
        turn.steps.push(...(more?.steps ?? []));
        turn.moreSteps = more?.moreSteps ?? "";
      }
      yield turn;
    }
  }

  /**
   * Reads a page of the tenants that have or had a thread, by name. It needs the verb "read". An
   * admin token gets all of them, and a grant only the tenant of its scope.
   * {@link Client.allTenants} goes through all pages.
   */
  listTenants(filter: NameFilter = {}, { limit = 0, page = "", signal = never }: PageOptions = {}): Promise<TenantPage> {
    return this.#call("client.list_tenants", {}, signal, (conn) => conn.listTenants(signal, filter, limit, page));
  }

  /** Goes through all tenants that fit the filter, and reads a page whenever it needs one. */
  allTenants(filter: NameFilter = {}, { signal }: CallOptions = {}): AsyncGenerator<Tenant, void> {
    return all(async (page) => {
      const { tenants, next } = await this.listTenants(filter, { page, signal });
      return { found: tenants, next };
    });
  }

  /**
   * Reads a page of the runtimes that have or had a thread, by name. It needs the verb "read". An
   * admin token gets all of them, and a grant only those that a thread of its tenant has or had.
   * {@link Client.allRuntimes} goes through all pages.
   */
  listRuntimes(filter: NameFilter = {}, { limit = 0, page = "", signal = never }: PageOptions = {}): Promise<RuntimePage> {
    return this.#call("client.list_runtimes", {}, signal, (conn) => conn.listRuntimes(signal, filter, limit, page));
  }

  /** Goes through all runtimes that fit the filter, and reads a page whenever it needs one. */
  allRuntimes(filter: NameFilter = {}, { signal }: CallOptions = {}): AsyncGenerator<Runtime, void> {
    return all(async (page) => {
      const { runtimes, next } = await this.listRuntimes(filter, { page, signal });
      return { found: runtimes, next };
    });
  }
}

/** Goes through the pages of a list. */
async function* all<T>(read: (page: string) => Promise<{ found: T[]; next: string }>): AsyncGenerator<T, void> {
  const seen = new Pages();
  for (let page = ""; ; ) {
    const { found, next } = await read(page);
    yield* found;
    if (!next) return;
    seen.add(next);
    page = next;
  }
}

/** The pages that somebody has read of a list. botcore never names one twice. If it did, reading on would never end. */
class Pages {
  readonly #seen = new Set<string>();

  add(page: string): void {
    if (this.#seen.has(page)) throw new BotcoreError("internal", "botcore named a page of the list again that was read already");
    this.#seen.add(page);
  }
}
