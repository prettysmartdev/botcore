// The one place in the SDK that talks to botcore. It connects, attaches the
// token, protocol version and lease, repeats calls where that is safe, and turns
// generated messages and error codes into plain types.

import * as http from "node:http";
import * as https from "node:https";

import type { MessageInitShape } from "@bufbuild/protobuf";
import type { Duration, Timestamp } from "@bufbuild/protobuf/wkt";
import { createClient } from "@connectrpc/connect";
import type { CallOptions, Client, Interceptor } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-node";

import {
  backoff,
  BotcoreError,
  Log,
  decodeJSON,
  formatGrant,
  hasCode,
  isPassing,
  isRetryable,
  moment,
  now,
  readerDelay,
  Lifetime,
  sleep,
  timer,
  TransportError,
} from "../core/index.js";
import type * as core from "../core/index.js";
import type { Event, Grant, Logger, Moment, Selector, Update } from "../core/index.js";
import { AnswerRefusal, ClientService, StepStatus, SubmitMode, SubscribeStart, ThreadStatus } from "../gen/botcore/v1/client_pb.js";
import { TurnStatus } from "../gen/botcore/v1/common_pb.js";
import type { Bot, ConnectedRunner, ListEventsResponse, SelectorSchema, SubscribeResponse, ThreadSummary, TurnSummary } from "../gen/botcore/v1/client_pb.js";
import type * as pbc from "../gen/botcore/v1/common_pb.js";
import * as pb from "../gen/botcore/v1/runtime_pb.js";
import { fromConnect } from "./errors.js";
import { Telemetry, traceHeaders, untraced, within } from "./telemetry.js";
import type { Context, MeterProvider, TracerProvider } from "./telemetry.js";
import type * as t from "./types.js";
import { checkURL } from "./url.js";

export { checkURL };
export { aborted, active, ofTurn, untraced, within } from "./telemetry.js";
export type { Attrs, CallSpan, Context, Fate, MeterProvider, Span, StepSpan, Telemetry, TracerProvider } from "./telemetry.js";
export type * from "./types.js";

/** The version of the schema this SDK speaks. */
export const protocolVersion = "2";

/** Carries protocolVersion on every request. */
export const versionHeader = "Botcore-Protocol-Version";

/** Carries the grant of a call, if it has one. */
export const grantHeader = "Botcore-Grant";

// Bounds how long an app's call is repeated. Calls under a lease are bounded by
// the lease's length instead.
const clientRetryFor = 5_000;
// How long insist repeats a call that botcore answers with nothing but internal errors.
const internalFor = 60_000;
// How long a call that insists goes without an answer before it is logged. A restart of botcore is
// mostly over by then.
const firstWarning = 10_000;
// The longest time between two such warnings. It doubles up to that.
const maxWarning = 600_000;

const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };
// Ends one attempt of a call that may be repeated, so that a dead connection
// doesn't use up all the time there is.
const attemptTimeout = 10_000;
const minBackoff = 50;
const maxBackoff = 1_000;
// How long a stream may say nothing before the connection counts as dead. botcore
// sends something well within it.
const silenceLimit = 60_000;

/**
 * As the reason of the signal that a runner runs under, this makes the runner
 * drop its threads the way a crash would: nothing is paused, stored or given up.
 * It is for tests, which can't kill a runner in their own process.
 */
export const crashed = new Error("the runner crashed");

type Unary<I, O> = (request: I, options?: CallOptions) => Promise<O>;

const effects = { pure: pb.Effect.PURE, idempotent: pb.Effect.IDEMPOTENT, once: pb.Effect.ONCE };
const threadStatuses: Partial<Record<string, ThreadStatus>> = {
  idle: ThreadStatus.IDLE,
  queued: ThreadStatus.QUEUED,
  running: ThreadStatus.RUNNING,
  parked: ThreadStatus.PARKED,
} satisfies Record<core.ThreadStatus, ThreadStatus>;

const turnStatuses = {
  queued: TurnStatus.QUEUED,
  running: TurnStatus.RUNNING,
  parked: TurnStatus.PARKED,
  done: TurnStatus.DONE,
  failed: TurnStatus.FAILED,
  cancelled: TurnStatus.CANCELLED,
} satisfies Record<core.TurnStatus, TurnStatus>;
const stepStatuses = {
  running: StepStatus.RUNNING,
  done: StepStatus.DONE,
  failed: StepStatus.FAILED,
  unknown: StepStatus.UNKNOWN,
  unfinished: StepStatus.UNFINISHED,
} satisfies Record<core.StepStatus, StepStatus>;

/** The name of a value from the schema. One that this version doesn't know is empty. */
const nameOf = <K extends string, V>(names: Record<K, V>, value: V): K | "" => (Object.keys(names) as K[]).find((name) => names[name] === value) ?? "";

const refusals: Partial<Record<AnswerRefusal, t.Answered["refusal"]>> = {
  [AnswerRefusal.ANSWERED]: "answered",
  [AnswerRefusal.EXPIRED]: "expired",
  [AnswerRefusal.TURN_ENDED]: "turn_ended",
};
const statuses = { done: TurnStatus.DONE, failed: TurnStatus.FAILED, cancelled: TurnStatus.CANCELLED };

/** What a call is for: the context with its span, and the headers that go with it. */
interface For {
  /** Without one, the call belongs to no span. */
  context?: Context;
  headers: Record<string, string>;
}

const nothing: For = { headers: {} };

/**
 * Begins a call. The span that it is for is the active one meanwhile. An instrumentation of HTTP makes
 * its own span below that, and names it in the header instead.
 */
const send = <T>(of: For, call: () => T): T => within(of.context ?? untraced(), call);

/** Opens a stream for the span and gives its messages. */
async function* receive<T>(of: For, open: () => AsyncIterable<T>): AsyncGenerator<T, void> {
  const from = send(of, () => open()[Symbol.asyncIterator]());
  let ended = false;
  try {
    for (;;) {
      const next = await send(of, () => from.next()).catch((err: unknown) => {
        ended = true;
        throw err;
      });
      if (next.done) {
        ended = true;
        return;
      }
      yield next.value;
    }
  } finally {
    if (!ended) await from.return?.();
  }
}

const bytes = (json: string) => new TextEncoder().encode(json);
const text = (json: Uint8Array) => new TextDecoder().decode(json);

export interface ConnOptions {
  url: string;
  token: string;
  grant?: Grant | undefined;
  /** Without them, it is the global ones of OpenTelemetry. */
  tracerProvider?: TracerProvider | undefined;
  meterProvider?: MeterProvider | undefined;
}

/** Makes calls to one botcore. It doesn't connect until the first call. */
export class Conn {
  readonly #agent: http.Agent;
  readonly #runtime: Client<typeof pb.RuntimeService>;
  readonly #client: Client<typeof ClientService>;
  /** Of a client's calls. The headers have the grant too. */
  readonly #for: For;
  /** Records what the user of the Conn does. */
  readonly telemetry: Telemetry;

  /** With share, it uses the connections of that Conn, and only the grant and what the calls are for count. */
  constructor(options: ConnOptions, share?: Conn, own = nothing) {
    this.#for = options.grant ? { ...own, headers: { ...own.headers, [grantHeader]: formatGrant(options.grant) } } : own;
    this.telemetry = share?.telemetry ?? new Telemetry(options.tracerProvider, options.meterProvider);
    if (share) {
      this.#agent = share.#agent;
      this.#runtime = share.#runtime;
      this.#client = share.#client;
      return;
    }
    checkURL(options.url);
    // A runner makes many small calls at once, all to the same host.
    const pool = { keepAlive: true, maxFreeSockets: 64 };
    this.#agent = /^https:/i.test(options.url) ? new https.Agent(pool) : new http.Agent(pool);
    const headers: Interceptor = (next) => (req) => {
      req.header.set("Authorization", `Bearer ${options.token}`);
      req.header.set(versionHeader, protocolVersion);
      return next(req);
    };
    const transport = createConnectTransport({
      baseUrl: options.url,
      httpVersion: "1.1",
      useBinaryFormat: true,
      nodeOptions: { agent: this.#agent },
      interceptors: [headers],
    });
    this.#runtime = createClient(pb.RuntimeService, transport);
    this.#client = createClient(ClientService, transport);
  }

  /** Returns a Conn whose client calls carry the grant. It shares the connections of this one. */
  withGrant(grant: Grant): Conn {
    // Without this, a caller without types could drop the grant by giving none.
    if (!grant) throw new BotcoreError("invalid", "the grant is missing");
    return new Conn({ url: "", token: "", grant }, this);
  }

  /** Returns a Conn whose client calls are for the span in a context. It shares the connections of this one. */
  under(ctx: Context): Conn {
    return new Conn({ url: "", token: "" }, this, { context: ctx, headers: { ...this.#for.headers, ...traceHeaders(ctx) } });
  }

  /** Closes the connections. Calls that are still open fail. */
  close(): void {
    this.#agent.destroy();
  }

  /**
   * Dials in and passes on what botcore sends, until the stream breaks or the
   * signal ends. It always ends with an error.
   */
  async work(signal: AbortSignal, hello: t.Hello, on: t.Notices): Promise<never> {
    const stream = new Lifetime(signal);
    const quiet = () => timer(() => stream.end(new TransportError("the work stream went silent")), silenceLimit);
    let silence = quiet();
    try {
      const open = () => this.#runtime.work(
        {
          runnerId: hello.runnerId,
          maxTurns: hello.maxTurns,
          runtimes: hello.runtimes.map((r) => ({ name: r.name, version: r.version, capabilities: capabilities(r) })),
        },
        { signal: stream.signal },
      );
      let first = true;
      for await (const { message } of receive(nothing, open)) {
        clearTimeout(silence);
        silence = quiet();
        this.telemetry.refresh();
        if (first) on.opened();
        first = false;
        switch (message.case) {
          case "offer":
            on.offer(fromOffer(message.value));
            break;
          case "cancel":
            on.cancel(message.value.threadId, message.value.turnId);
            break;
          case "wake":
            on.wake(message.value.threadId);
            break;
          case "deleted": {
            const { id, take, threadId, runtime, scope, refs } = message.value;
            on.deleted({ id, take, thread: threadId, runtime, scope, refs: fromRefs(refs) });
          }
        }
      }
    } catch (err) {
      throw fromConnect(stream.signal, err);
    } finally {
      clearTimeout(silence);
      stream.end(new Error("the work stream is over"));
    }
    throw new TransportError("the work stream ended");
  }

  /** Renews leases. It keeps trying for about as long as limit. */
  async heartbeat(signal: AbortSignal, limit: number, runnerId: string, leases: t.Lease[]): Promise<t.LeaseState[]> {
    const lifetime = new Lifetime(signal);
    const deadline = timer(() => lifetime.end(new TransportError("the heartbeat took too long")), limit);
    try {
      const res = await repeat(lifetime.signal, limit, this.#runtime.heartbeat, {
        runnerId,
        leases: leases.map(toLease),
      });
      return res.leases.map((s) => ({
        thread: s.threadId,
        lost: s.lost,
        notRenewed: s.notRenewed,
        cancelled: s.cancelledTurnId,
        waiting: s.waiting,
      }));
    } finally {
      clearTimeout(deadline);
      lifetime.end(undefined);
    }
  }

  /**
   * Confirms a deletion. The take is that of the last notice, or it changes nothing.
   * It is repeated: a second call finds the deletion gone, which is what it asks for.
   */
  async deletionDone(signal: AbortSignal, runnerId: string, id: bigint, take: string): Promise<void> {
    await repeat(signal, clientRetryFor, this.#runtime.deletionDone, { runnerId, id, take });
  }

  /** Makes a client call that isn't safe to repeat. */
  async #once<I, O>(signal: AbortSignal, call: Unary<I, O>, request: I): Promise<O> {
    // Without this, a call under a signal that has ended might still be sent.
    signal.throwIfAborted();
    try {
      return await send(this.#for, () => call(request, { signal, headers: this.#for.headers }));
    } catch (err) {
      throw fromConnect(signal, err);
    }
  }

  /** Makes a client call that is safe to repeat. */
  #repeat<I, O>(signal: AbortSignal, call: Unary<I, O>, request: I): Promise<O> {
    return repeat(signal, clientRetryFor, call, request, this.#for);
  }

  /** Makes a thread. It isn't repeated: a second call would make a second thread. */
  async createThread(signal: AbortSignal, { scope, labels, runtime, bot }: t.NewThread): Promise<string> {
    checkScope(scope);
    if (runtime && bot) throw new BotcoreError("invalid", "a thread takes a runtime or a bot, not both");
    const agent = bot ? { case: "bot" as const, value: bot } : runtime ? { case: "runtime" as const, value: runtime } : { case: undefined };
    return (await this.#once(signal, this.#client.createThread, { scope, labels, agent })).threadId;
  }

  /** Queues a turn, or steers the running one. It is repeated after a transport error only if it has a key. */
  async submit(signal: AbortSignal, { thread, input, key, steer }: t.Submit): Promise<t.Submitted> {
    const request = { threadId: thread, input, key, mode: steer ? SubmitMode.STEER : SubmitMode.QUEUE };
    const res = key ? await this.#repeat(signal, this.#client.submit, request) : await this.#once(signal, this.#client.submit, request);
    return { turn: res.turnId, created: res.created, steered: res.steered };
  }

  /**
   * Answers a question. It isn't repeated: if the first call got through and its response was
   * lost, the second would report "not accepted" for an answer that was.
   */
  async answer(signal: AbortSignal, thread: string, turn: string, key: string, answer: string): Promise<t.Answered> {
    const got = await this.#once(signal, this.#client.answer, { threadId: thread, turnId: turn, key, answer: bytes(answer) });
    const refusal = refusals[got.refusal];
    return { accepted: got.accepted, ...(refusal && { refusal }) };
  }

  /** Cancels a turn, or every unfinished turn of a thread or of a tree. */
  async cancel(signal: AbortSignal, target: "turnId" | "threadId" | "treeId", id: string): Promise<void> {
    await this.#repeat(signal, this.#client.cancel, { target: { case: target, value: id } });
  }

  /**
   * Deletes a thread and, with tree, every thread below it. It isn't repeated: a second call
   * would report "not found" for a delete that worked.
   */
  async delete(signal: AbortSignal, thread: string, tree: boolean): Promise<void> {
    await this.#once(signal, this.#client.delete, { threadId: thread, tree });
  }

  /**
   * Stores a new version of a bot, unless the newest is the same. That is why it can be
   * repeated: a second call finds the version the first one stored, and reports created as false.
   */
  async putBot(signal: AbortSignal, bot: Omit<t.Bot, "version">): Promise<{ bot: t.Bot; created: boolean }> {
    const res = await this.#repeat(signal, this.#client.putBot, bot);
    return { bot: fromBot(res.bot), created: res.created };
  }

  /** Reads a version of a bot, or the newest one if version is 0. */
  async getBot(signal: AbortSignal, name: string, version: number): Promise<t.Bot> {
    return fromBot((await this.#repeat(signal, this.#client.getBot, { name, version: int32(version, "version") })).bot);
  }

  /** Reads one page of a list of threads, and the token of the next page. A limit of 0 leaves the size to botcore. */
  async listThreads(signal: AbortSignal, f: core.ThreadFilter, limit: number, page: string): Promise<{ threads: core.ThreadSummary[]; next: string }> {
    if (f.under !== undefined) checkScope(f.under);
    const status = f.status ? threadStatuses[f.status] : ThreadStatus.UNSPECIFIED;
    if (status === undefined) throw new BotcoreError("invalid", `there is no thread status ${JSON.stringify(f.status)}`);
    const res = await this.#repeat(signal, this.#client.listThreads, {
      ...(f.under && { under: { tiers: f.under } }),
      runtime: f.runtime ?? "",
      status,
      idPrefix: f.idPrefix ?? "",
      limit: int32(limit, "limit"),
      pageToken: page,
    });
    return { threads: res.threads.map(fromSummary), next: res.nextPageToken };
  }

  /** Reads one page of the list of runners, and the token of the next page. */
  async listRunners(signal: AbortSignal, limit: number, page: string): Promise<{ runners: core.ConnectedRunner[]; next: string }> {
    const res = await this.#repeat(signal, this.#client.listRunners, { limit: int32(limit, "limit"), pageToken: page });
    return { runners: res.runners.map(fromRunner), next: res.nextPageToken };
  }

  /** Reads one page of the list of a thread's turns, and the token of the next page. */
  async listTurns(signal: AbortSignal, thread: string, limit: number, page: string): Promise<{ turns: core.TurnSummary[]; next: string }> {
    const res = await this.#repeat(signal, this.#client.listTurns, { threadId: thread, limit: int32(limit, "limit"), pageToken: page });
    return { turns: res.turns.map(fromTurn), next: res.nextPageToken };
  }

  /** Reads one page of the list of tenants, and the token of the next page. */
  async listTenants(signal: AbortSignal, { ids = [] }: core.NameFilter, limit: number, page: string): Promise<{ tenants: core.Tenant[]; next: string }> {
    const res = await this.#repeat(signal, this.#client.listTenants, { ids, limit: int32(limit, "limit"), pageToken: page });
    return { tenants: res.tenants.map(({ id, name }) => ({ id, name })), next: res.nextPageToken };
  }

  /** Reads one page of the list of runtimes, and the token of the next page. */
  async listRuntimes(signal: AbortSignal, { ids = [] }: core.NameFilter, limit: number, page: string): Promise<{ runtimes: core.Runtime[]; next: string }> {
    const res = await this.#repeat(signal, this.#client.listRuntimes, { ids, limit: int32(limit, "limit"), pageToken: page });
    return { runtimes: res.runtimes.map(({ id, name }) => ({ id, name })), next: res.nextPageToken };
  }

  /** Reads one page of a thread's log, and says where the log ends. A limit of 0 leaves the size of the page to botcore. */
  async listEvents(signal: AbortSignal, thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }> {
    return fromPage(await this.#repeat(signal, this.#client.listEvents, toPage(thread, after, limit)));
  }

  /**
   * Gives the updates of a subscription until the signal ends, whose reason it then throws. When
   * the connection breaks, or botcore is unavailable or busy when it connects again, it goes on
   * from the last cursor, for as long as it takes. Only if the very first connection can't be
   * made, it gives up after a few seconds, or at once if botcore is busy. The reader can take its
   * time. ctx has the span that the calls are for, if any.
   */
  async *subscribe(signal: AbortSignal, { selector, cursor, beginning }: t.Subscribe, ctx: Context): AsyncGenerator<Update, never> {
    const begun = now();
    let first = true;
    for (let attempt = 0, connection = 1; ; attempt++, connection++) {
      let opened = false;
      try {
        for await (const u of this.#connect(signal, { selector, cursor, beginning }, ctx, connection)) {
          first = false;
          opened = true;
          attempt = -1;
          if (u.type !== "text") cursor = u.cursor;
          yield u;
        }
      } catch (err) {
        if (!isRetryable(err) || (first && (!isPassing(err) || now() - begun > clientRetryFor))) throw err;
      }
      if (opened) this.telemetry.restart();
      await sleep(readerDelay(Math.max(attempt, 0)), signal);
    }
  }

  /**
   * One connection of a subscription, the first being number 1. Its span ends when the first message
   * is there: a stream can last for days, and a span shouldn't.
   */
  async *#connect(signal: AbortSignal, s: t.Subscribe, ctx: Context, connection: number): AsyncGenerator<Update, void> {
    const { selector: of } = s;
    const span = this.telemetry.call(ctx, "client.subscribe", {
      ...("thread" in of && { thread: of.thread }), attempt: connection,
    });
    let connecting = true;
    try {
      for await (const u of this.under(span.context).#follow(signal, s)) {
        if (connecting) {
          connecting = false;
          span.endCall();
        }
        yield u;
      }
    } catch (err) {
      if (connecting) span.failCall(signal, err);
      connecting = false;
      throw err;
    } finally {
      if (connecting) span.endCall();
    }
  }

  /** The messages of one connection. If it breaks, that is a TransportError. */
  async *#follow(signal: AbortSignal, { selector, cursor, beginning }: t.Subscribe): AsyncGenerator<Update, never> {
    signal.throwIfAborted();
    const stream = new Lifetime(signal);
    const quiet = () => timer(() => stream.end(new TransportError("the subscription went silent")), silenceLimit);
    let silence = quiet();
    const start = beginning && !cursor ? SubscribeStart.BEGINNING : SubscribeStart.NOW;
    const request = { selector: toSelector(selector), cursor, start };
    const messages = receive(this.#for, () => this.#client.subscribe(request, { signal: stream.signal, headers: this.#for.headers }));
    try {
      for (;;) {
        let next;
        try {
          next = await messages.next();
        } catch (err) {
          throw fromConnect(stream.signal, err);
        }
        if (next.done) throw new TransportError("the subscription ended");
        clearTimeout(silence); // the time that the reader takes doesn't count
        const update = fromUpdate(next.value);
        if (update) yield update;
        silence = quiet();
      }
    } finally {
      clearTimeout(silence);
      stream.end(new Error("the subscription is over"));
    }
  }

  /**
   * Returns the calls for one lease, which lasts ttl milliseconds. They say in log when they have to
   * wait for botcore.
   */
  held(lease: t.Lease, ttl: number, log = new Log(silent)): Held {
    return new Held(this.#runtime, this.#client, toLease(lease), ttl, log);
  }
}

/**
 * Makes the calls that need a lease, and attaches it to each. All of them are safe
 * to repeat under the same lease, so they are. Most stop after as long as the lease can last
 * without being renewed.
 */
export class Held {
  readonly #calls: Client<typeof pb.RuntimeService>;
  readonly #client: Client<typeof ClientService>;
  readonly #lease: ReturnType<typeof toLease>;
  readonly #log: Log;
  readonly #for: For;
  #limit: number;

  constructor(
    calls: Client<typeof pb.RuntimeService>, client: Client<typeof ClientService>, lease: ReturnType<typeof toLease>, ttl: number,
    log: Log, own = nothing,
  ) {
    this.#calls = calls;
    this.#client = client;
    this.#lease = lease;
    this.#limit = ttl;
    this.#log = log;
    this.#for = own;
  }

  /** Returns the same calls for the span in a context. */
  under(ctx: Context): Held {
    return new Held(this.#calls, this.#client, this.#lease, this.#limit, this.#log, { context: ctx, headers: traceHeaders(ctx) });
  }

  /** Makes a call that stores something, with insist or with repeat. */
  #persist<I, O>(signal: AbortSignal, insisting: boolean, name: string, call: Unary<I, O>, request: I): Promise<O> {
    if (insisting) return insist(signal, this.#limit, this.#log.with({ call: name }), call, request, this.#for);
    return repeat(signal, this.#limit, call, request, this.#for);
  }

  /** Notes how long the lease lasts from now on. The lease of an offer is shorter than that of a turn. */
  lasts(ttl: number): void {
    this.#limit = ttl;
  }

  /**
   * Accepts a turn that was offered. Only this starts it. runtime is the one that will run it. It is
   * repeated until botcore answers: once the turn has started, a second call returns the same. sent
   * is when the call that was answered was sent: it extended the lease, and those before it may not
   * have arrived.
   *
   * After an error, nobody knows whether the turn has started.
   */
  async acceptTurn(signal: AbortSignal, turn: string, runtime: core.RuntimeInfo): Promise<t.Accepted & { sent: Moment }> {
    let sent = moment();
    const call: typeof this.#calls.acceptTurn = (request, options) => {
      sent = moment();
      return this.#calls.acceptTurn(request, options);
    };
    const { assignment, offer } = await insist(signal, this.#limit, this.#log.with({ call: "AcceptTurn" }), call, {
      lease: this.#lease,
      turnId: turn,
      runtimeVersion: runtime.version,
      capabilities: capabilities(runtime),
    });
    if (assignment) return { sent, assignment: fromAssignment(assignment) };
    return { sent, ...(offer && { offer: fromOffer(offer) }) };
  }

  /** Records the intent to run a step, or returns its stored result. */
  async beginStep(signal: AbortSignal, { turn, key, step, rerun = false }: t.Begin): Promise<t.Outcome> {
    const { outcome } = await repeat(signal, this.#limit, this.#calls.beginStep, {
      lease: this.#lease,
      turnId: turn,
      key,
      step: toStep(step),
      rerun,
    }, this.#for);
    switch (outcome.case) {
      case "run":
        return { decision: "run", attempt: outcome.value.attempt };
      case "done": {
        const { result } = outcome.value;
        if (result.case === "error") return { decision: "done", result: { error: result.value.message } };
        return { decision: "done", result: { value: result.value ? text(result.value) : "" } };
      }
      case "unknown":
      case "parked":
        return { decision: outcome.case };
      case "wait":
        return { decision: "wait", retryAfter: fromDuration(outcome.value.retryAfter) };
      default:
        return { decision: "other" };
    }
  }

  /**
   * Stores a step's result, events, refs and jobs together. botcore stores only the first outcome of
   * a step, and answers a repeat of it with a success.
   *
   * With insisting, it is repeated until botcore gives a definite answer or the signal ends: for work
   * that must not be done again.
   */
  async commitStep(signal: AbortSignal, c: t.Commit, insisting: boolean): Promise<void> {
    await this.#persist(signal, insisting, "CommitStep", this.#calls.commitStep, {
      lease: this.#lease,
      turnId: c.turn,
      key: c.key,
      result: {
        result:
          "error" in c.result
            ? { case: "error", value: { message: c.result.error.toWellFormed() } }
            : { case: "value", value: bytes(c.result.value) },
      },
      events: c.events.map((e) => ({ type: e.type, id: e.id, data: bytes(e.data) })),
      refs: c.refs,
      outbox: toOutbox(c.outbox),
    });
  }

  /**
   * Stores a piece of a step's text. offset is where it starts in the step's text, in bytes.
   * insisting is as for commitStep.
   */
  async streamText(signal: AbortSignal, turn: string, key: string, offset: number, piece: string, insisting: boolean): Promise<void> {
    await this.#persist(signal, insisting, "StreamText", this.#calls.streamText, {
      lease: this.#lease,
      turnId: turn,
      stepKey: key,
      offset: BigInt(offset),
      text: piece,
    });
  }

  /** Sends a piece of a step's text to live readers without storing it. It is tried once. */
  async earlyText(signal: AbortSignal, turn: string, key: string, offset: number, piece: string): Promise<void> {
    signal.throwIfAborted();
    try {
      const request = { lease: this.#lease, turnId: turn, stepKey: key, offset: BigInt(offset), text: piece, early: true };
      await send(this.#for, () => this.#calls.streamText(request, { signal, headers: this.#for.headers }));
    } catch (err) {
      throw fromConnect(signal, err);
    }
  }

  /**
   * Ends a turn. It returns the thread's next turn, for the runner to accept under the same
   * lease, or undefined if there is none. The lease goes on either way.
   *
   * What the turn did is only here until botcore has it, so this is repeated until botcore gives a
   * definite answer or the signal ends.
   */
  async endTurn(signal: AbortSignal, e: t.End): Promise<t.Offer | undefined> {
    const request = {
      lease: this.#lease,
      turnId: e.turn,
      status: statuses[e.status],
      result: bytes(e.result ?? ""),
      error: (e.error ?? "").toWellFormed(),
      outbox: toOutbox(e.outbox),
    };
    const { offer } = await insist(signal, this.#limit, this.#log.with({ call: "EndTurn" }), this.#calls.endTurn, request, this.#for);
    return offer && fromOffer(offer);
  }

  /**
   * Asks for the next turn of a thread that is held with no turn running, for the runner to
   * accept. It returns undefined if there is none. runtime is the one that would run it. It starts
   * nothing, so it can be repeated and can arrive late.
   */
  async nextTurn(signal: AbortSignal, runtime: core.RuntimeInfo): Promise<t.Offer | undefined> {
    const { offer } = await repeat(signal, this.#limit, this.#calls.nextTurn, {
      lease: this.#lease,
      runtimeVersion: runtime.version,
      capabilities: capabilities(runtime),
    });
    return offer && fromOffer(offer);
  }

  /**
   * Stores refs outside a step, and can give the thread up. It is repeated then too: if
   * the first call got through, the lease is gone and the second is refused with
   * lease_lost, so it can't overwrite the refs of the next owner. After a release, that
   * error therefore means that the thread is given up, one way or the other.
   *
   * With unstarted, it is repeated for as long as the signal lasts: without the call, the turn
   * counts as one that has run.
   */
  async saveRefs(signal: AbortSignal, s: t.Save): Promise<void> {
    const request = { lease: this.#lease, refs: s.refs, release: s.release, unstartedTurnId: s.unstarted, stoppedTurnId: s.stopped ?? "" };
    await this.#persist(signal, !!s.unstarted, "SaveRefs", this.#calls.saveRefs, request);
  }

  /**
   * Reads one page of a log, and says where the log ends. The thread is the one under the
   * lease, its parent or one of its children: a runner's token reads no other.
   */
  async listEvents(signal: AbortSignal, thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }> {
    const request = { ...toPage(thread, after, limit), lease: this.#lease };
    return fromPage(await repeat(signal, this.#limit, this.#client.listEvents, request, this.#for));
  }
}

/**
 * Makes a call that is safe to repeat. It tries again after transport errors and while
 * botcore is unavailable, for about as long as limit, and gives up early when the signal ends.
 */
async function repeat<I, O>(
  signal: AbortSignal, limit: number, call: Unary<I, O>, request: I, of = nothing,
): Promise<O> {
  const deadline = now() + limit;
  for (let attempt = 0; ; attempt++) {
    // Without this, a call under a signal that has ended might still be sent.
    signal.throwIfAborted();
    try {
      return await send(of, () => call(request, { signal, headers: of.headers, timeoutMs: attemptFor(limit) }));
    } catch (thrown) {
      // Judged by the caller's signal: the end of one attempt is a reason to try
      // again, and the end of the signal isn't.
      const err = fromConnect(signal, thrown);
      const wait = backoff(attempt, minBackoff, maxBackoff);
      if (!isPassing(err) || now() + wait > deadline) throw err;
      await sleep(wait, signal);
    }
  }
}

/** How long one attempt of a call may take. */
function attemptFor(limit: number): number {
  return Math.ceil(Math.min(attemptTimeout, Math.max(limit / 2, minBackoff)));
}

/**
 * Makes a call whose answer matters more than anything else the caller could do. It repeats it
 * until botcore gives a definite answer or the signal ends, however long that takes. Being
 * unavailable or busy is none. An internal error counts as definite when nothing else came for a
 * minute: a lasting fault in botcore must not hold the caller for good. While it waits, it says so in
 * the log now and then: from outside, the caller looks healthy.
 */
async function insist<I, O>(
  signal: AbortSignal, limit: number, log: Log, call: Unary<I, O>, request: I, of = nothing,
): Promise<O> {
  let broken: number | undefined; // since when there were only internal errors
  const begun = now();
  let [warned, pause] = [begun, firstWarning];
  for (let attempt = 0; ; attempt++) {
    signal.throwIfAborted();
    try {
      return await send(of, () => call(request, { signal, headers: of.headers, timeoutMs: attemptFor(limit) }));
    } catch (thrown) {
      const err = fromConnect(signal, thrown);
      if (signal.aborted) throw err;
      if (isRetryable(err)) broken = undefined;
      else if (!hasCode(err, "internal")) throw err;
      else if (now() - (broken ??= now()) >= internalFor) throw err;
      if (now() - warned >= pause) {
        const waited = `${Math.round((now() - begun) / 1_000)}s`;
        log.warn("botcore gives no definite answer, trying again", { for: waited, error: err });
        [warned, pause] = [now(), Math.min(2 * pause, maxWarning)];
      }
    }
    await sleep(backoff(attempt, minBackoff, maxBackoff), signal);
  }
}

/** Without types it is easy to give a single name, which would be taken for a list of its letters. */
function checkScope(scope: readonly string[]): void {
  if (!Array.isArray(scope) || !scope.every((tier) => typeof tier === "string")) {
    throw new BotcoreError("invalid", "a scope has to be a list of names, such as [\"acme\"]");
  }
}

function whole(n: number, name: string): number {
  if (!Number.isSafeInteger(n)) throw new BotcoreError("invalid", `${name} is not a whole number that JavaScript can hold: ${n}`);
  return n;
}

/** Keeps a number that is too large for the schema at the largest one there is. */
function int32(n: number, name: string): number {
  return Math.max(-(2 ** 31), Math.min(whole(n, name), 2 ** 31 - 1));
}

function capabilities(r: core.RuntimeInfo) {
  return { replay: r.replay, steer: r.steer, park: r.park };
}

function toOutbox(jobs: t.Job[] = []) {
  return jobs.map((j) => ({ queue: j.queue, kind: j.kind, data: bytes(j.data) }));
}

function toPage(thread: string, after: number, limit: number) {
  return { threadId: thread, afterSeq: BigInt(whole(after, "after")), limit: int32(limit, "limit") };
}

function fromPage(res: ListEventsResponse): { events: Event[]; lastSeq: number } {
  return { events: res.events.map(fromEvent), lastSeq: Number(res.lastSeq) };
}

function toLease(l: t.Lease) {
  return { threadId: l.thread, epoch: l.epoch, runnerId: l.runnerId };
}

function toStep(step: t.Begin["step"]): NonNullable<MessageInitShape<typeof pb.BeginStepRequestSchema>["step"]> {
  switch (step.kind) {
    case "step":
      return { case: "effect", value: effects[step.effect] ?? pb.Effect.UNSPECIFIED };
    case "ask":
      return { case: "ask", value: { question: bytes(step.question) } };
    case "spawn":
      return { case: "spawn", value: { runtime: step.runtime, bot: step.bot, input: step.input, refs: step.refs } };
    case "join":
      return { case: "join", value: { threadIds: step.threads } };
    case "steer":
      return { case: "steer", value: {} };
  }
}

function fromEvent(e: pbc.Event): Event {
  const json = text(e.data);
  return {
    thread: e.threadId,
    seq: Number(e.seq),
    turn: e.turnId,
    stepKey: e.stepKey,
    type: e.type,
    id: e.id,
    data: json ? decodeJSON(json) : undefined,
    json,
    time: fromTimestamp(e.time),
  };
}

/** Cuts off what is smaller than a millisecond, as every SDK does. */
function fromTimestamp(t: Timestamp | undefined): Date {
  return new Date(t ? Number(t.seconds) * 1000 + Math.floor(t.nanos / 1e6) : 0);
}

function toSelector(s: Selector): MessageInitShape<typeof SelectorSchema> {
  if ("thread" in s) return { rule: { case: "threadId", value: s.thread } };
  if ("tree" in s) return { rule: { case: "treeId", value: s.tree } };
  if ("under" in s) checkScope(s.under);
  if ("under" in s) return { rule: { case: "under", value: { tiers: s.under } } };
  if ("anyOf" in s) return { rule: { case: "anyOf", value: { selectors: s.anyOf.map(toSelector) } } };
  return {}; // which botcore refuses
}

/** Reads a message. One of a kind that a newer botcore added still moves the cursor. */
function fromUpdate({ cursor, message }: SubscribeResponse): Update | undefined {
  switch (message.case) {
    case "event":
      return { type: "event", cursor, event: fromEvent(message.value) };
    case "earlyText": {
      const { threadId, turnId, stepKey, attempt, offset, text } = message.value;
      return { type: "text", text: { thread: threadId, turn: turnId, stepKey, attempt, offset: Number(offset), text } };
    }
    case "reload":
      return { type: "reload", cursor };
    default:
      return cursor ? { type: "checkpoint", cursor, live: message.case === "checkpoint" && message.value.live } : undefined;
  }
}

function fromBot(b: Bot | undefined): t.Bot {
  return { name: b?.name ?? "", version: b?.version ?? 0, runtime: b?.runtime ?? "", refs: b?.refs ?? {} };
}

function fromSummary(s: ThreadSummary): core.ThreadSummary {
  const status = (Object.keys(threadStatuses) as core.ThreadStatus[]).find((name) => threadStatuses[name] === s.status) ?? "";
  const { id, scope, runtime, bot, botVersion, unfinishedTurns, runtimeVersion, questionOpen, runnerId: runner, leaseExpired } = s;
  return {
    id, scope, runtime, bot, botVersion, status, unfinishedTurns, runtimeVersion, questionOpen, runner, leaseExpired,
    created: fromTimestamp(s.createdAt),
    active: fromTimestamp(s.activeAt),
  };
}

function fromTurn({ id, status, attempts, runtimeVersion, questionOpen, createdAt, startedAt, endedAt, steps, moreSteps }: TurnSummary): core.TurnSummary {
  return {
    id, status: nameOf(turnStatuses, status), attempts, runtimeVersion, questionOpen,
    created: fromTimestamp(createdAt),
    started: startedAt && fromTimestamp(startedAt),
    ended: endedAt && fromTimestamp(endedAt),
    steps: steps.map(({ key, effect, status, attempts, beganAt }) => ({
      key, effect: nameOf(effects, effect), status: nameOf(stepStatuses, status), attempts, began: fromTimestamp(beganAt),
    })),
    moreSteps,
  };
}

function fromRunner(r: ConnectedRunner): core.ConnectedRunner {
  return {
    id: r.id,
    token: r.tokenId,
    runtimes: r.runtimes.map(({ name, version, capabilities: c }) => ({ name, version, replay: !!c?.replay, steer: !!c?.steer, park: !!c?.park })),
    tenants: r.tenants,
    maxThreads: r.maxThreads,
    heldThreads: r.heldThreads,
    connected: fromTimestamp(r.connectedAt),
    seen: fromTimestamp(r.seenAt),
    instance: r.instanceId,
    protocol: r.protocolVersion,
  };
}

function fromDuration(d: Duration | undefined): number {
  return d ? Number(d.seconds) * 1000 + d.nanos / 1e6 : 0;
}

function fromRefs(refs: Record<string, pbc.Ref>): Record<string, t.Ref> {
  return Object.fromEntries(Object.entries(refs).map(([k, r]) => [k, { value: r.value, seq: Number(r.seq) }]));
}

function fromLease(l: pbc.Lease | undefined): t.Lease {
  return { thread: l?.threadId ?? "", epoch: l?.epoch ?? 0n, runnerId: l?.runnerId ?? "" };
}

function fromOffer(o: pb.TurnOffer): t.Offer {
  return { lease: fromLease(o.lease), turn: o.turnId, runtime: o.runtime, ttl: fromDuration(o.leaseTtl) };
}

function fromAssignment(a: pb.Assignment): t.Assignment {
  return {
    lease: fromLease(a.lease),
    ttl: fromDuration(a.leaseTtl),
    thread: {
      id: a.thread?.id ?? "",
      scope: a.thread?.scope ?? [],
      runtime: a.thread?.runtime ?? "",
      refs: fromRefs(a.thread?.refs ?? {}),
      lastSeq: Number(a.thread?.lastSeq ?? 0),
    },
    turn: {
      id: a.turn?.id ?? "",
      input: (a.turn?.input ?? []).map((m) => ({ role: m.role, text: m.text })),
      ...(a.turn?.attempt && { attempt: a.turn.attempt }),
      ...(a.turn?.trace && { trace: { parent: a.turn.trace.traceparent, state: a.turn.trace.tracestate } }),
      ...(a.turn?.runtimeId && { runtimeId: a.turn.runtimeId }),
      ...(a.turn?.tenantId && { tenantId: a.turn.tenantId }),
    },
  };
}
