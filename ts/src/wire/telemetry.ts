// The one place in the SDK that names what it measures: every span with its attributes,
// and every metric with its labels. It uses only the API of OpenTelemetry. What becomes of
// the data is up to the program. Without providers in it nothing is recorded, and what is left is
// the passing on of a trace that somebody else began.
//
// The SDK for Go has the same names, in sdk/internal/wire/telemetry.go. The keys are also those
// of botcore's own spans. A new one goes in all of them, and in the tables of
// aspec/devops/operations.md. It is an id, a number or one of a few words. It is never input,
// output, a result, a ref, a token, a grant or the text of an error, and no name that somebody has
// chosen: a tenant and a runtime have the identifiers that botcore makes for them, and a step's key
// isn't there at all.
//
// It is also the one place that calls a provider. That is code of the program's, or of somebody
// else's, and whatever it does must not change what becomes of a turn. So each function here that
// calls one goes on when it throws, as if there were no provider. The rest of the SDK can rely on
// it.

import { context, createContextKey, createTraceState, diag, INVALID_SPAN_CONTEXT, isSpanContextValid, metrics, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace, ValueType } from "@opentelemetry/api";
import type { Attributes, Context, Counter, MeterProvider, Span as ApiSpan, SpanContext, Tracer, TracerProvider } from "@opentelemetry/api";

import { BotcoreError, findCause, isUnreachable, parseTraceparent, toError } from "../core/index.js";
import type { ErrorCode } from "../core/index.js";
import type { TraceContext } from "./types.js";

export type { Context, MeterProvider, TracerProvider } from "@opentelemetry/api";

/** Names the code that the data comes from. */
const scopeName = "@botcore/sdk";

/** Everything is counted in whole numbers. */
const valueType = ValueType.INT;

/** The spans of a runner. `turn` is one run of a turn, and `step` a step whose work the runner does. botcore does the work of the others. */
export type StepSpan = "step" | "ask" | "steer" | "spawn" | "join";
const turnSpan = "turn";

/**
 * The spans of a client, one for each kind of call. The last is the making of one connection for a
 * subscription, and ends when the first message is there.
 */
export type CallSpan =
  | "client.create"
  | "client.submit"
  | "client.answer"
  | "client.cancel"
  | "client.delete"
  | "client.events"
  | "client.put_bot"
  | "client.get_bot"
  | "client.list_threads"
  | "client.list_turns"
  | "client.list_runners"
  | "client.list_tenants"
  | "client.list_runtimes"
  | "client.subscribe";

/**
 * What became of a turn or a step. The metric of the turns has the same words.
 *
 * - `replayed`: a step that was not run, because its result was stored.
 * - `unknown`: work that may be done or not: a once step whose outcome is unknown, or a turn whose
 *   end botcore didn't confirm.
 * - `lost`: the runner doesn't have the thread any more.
 * - `stopped`: the runner stops and leaves the turn to another one.
 */
export type Fate = "done" | "failed" | "cancelled" | "parked" | "replayed" | "unknown" | "lost" | "stopped";

/**
 * What a span says about itself. Only what is set is recorded. There is no way to add anything
 * else, so this is all that can get out.
 */
export interface Attrs {
  thread?: string;
  turn?: string;
  /** This and the next are the identifiers that came with the turn. */
  tenantId?: string | undefined;
  runtimeId?: string | undefined;
  /** Of a submit. */
  mode?: string;
  /** Of a step. */
  effect?: string;
  status?: Fate;
  /** Of a client's call, one of a few words. */
  outcome?: string;
  attempt?: number | undefined;
}

const keyThread = "botcore.thread.id";
const keyTurn = "botcore.turn.id";
const keyTenant = "botcore.tenant.id";
const keyRuntime = "botcore.runtime.id";
const keyMode = "botcore.submit.mode";
const keyEffect = "botcore.step.effect";
const keyStatus = "botcore.status";
const keyOutcome = "botcore.outcome";
const keyAttempt = "botcore.attempt";
/** Has the code of an error, such as "busy". */
const keyError = "error.type";

function attributes(a: Attrs): Attributes {
  const all: Attributes = {
    [keyThread]: ident(a.thread),
    [keyTurn]: ident(a.turn),
    [keyTenant]: identifier("t", a.tenantId),
    [keyRuntime]: identifier("r", a.runtimeId),
    [keyMode]: a.mode,
    [keyEffect]: a.effect,
    [keyStatus]: a.status,
    [keyOutcome]: a.outcome,
    [keyAttempt]: a.attempt,
  };
  return Object.fromEntries(Object.entries(all).filter(([, value]) => value));
}

/**
 * Leaves out what doesn't have the form of botcore's ids, a UUID in small letters. A client's caller
 * can have taken it from a request, where anything can be in its place, such as a token.
 */
const ident = (id: unknown) =>
  typeof id === "string" && id.length === 36 && /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id) ? id : undefined;

/**
 * Leaves out what doesn't have the form of the identifiers that botcore makes for names. So no name
 * can get out, whatever is sent in the place of one.
 */
const identifier = (prefix: "t" | "r", id: unknown) =>
  typeof id === "string" && id.length === 18 && id.startsWith(`${prefix}_`) && /^[0-9a-f]{16}$/.test(id.slice(2)) ? id : undefined;

/**
 * The label of a runtime whose identifier the runner doesn't know, because botcore is older than the
 * field that has it or couldn't read it. botcore's own metrics have the same word.
 */
const unnamed = "other";

const codes = {
  lease_lost: true, parked: true, busy: true, denied: true, not_found: true, unsupported_version: true, outcome_unknown: true,
  invalid: true, limit_exceeded: true, has_children: true, internal: true, unavailable: true, cancelled: true,
} satisfies Record<ErrorCode, true>;

/**
 * Names a kind of error, and never has a part of its text. An error that isn't botcore's is "other",
 * and so is a code that a runtime made up.
 */
function errorType(err: unknown): string {
  const known = findCause(err, (e): e is BotcoreError => e instanceof BotcoreError);
  if (known) return Object.hasOwn(codes, known.code) ? known.code : "other";
  if (isUnreachable(err)) return "unreachable";
  return isLate(err) ? "deadline_exceeded" : "other";
}

/** Reports whether err is what a signal of AbortSignal.timeout has as its reason. */
const isLate = (err: unknown) => findCause(err, (e): e is Error => e instanceof Error && e.name === "TimeoutError") !== undefined;

/**
 * Reports whether err says no more than that the caller ended the signal itself, before a deadline
 * did. Both the reason and err can be the caller's own, and break when they are read.
 */
export function aborted(signal: AbortSignal, err: unknown): boolean {
  if (!signal.aborted || isLate(toError(signal.reason))) return false;
  return err === signal.reason || toError(err).name === "AbortError";
}

/**
 * Calls a provider. If that throws, it returns undefined. It tells the logger of OpenTelemetry,
 * without the text of the exception, which can have anything in it.
 */
function safely<T>(doing: string, call: () => T): T | undefined {
  try {
    return call();
  } catch {
    try {
      diag.error(`botcore: a provider of telemetry threw while ${doing}`);
    } catch {
      // The logger is the program's too.
    }
    return undefined;
  }
}

/** One span that was started. */
export class Span {
  readonly #span: ApiSpan;

  /** Made by {@link Telemetry}. The context has the span in it. */
  constructor(
    readonly context: Context,
    span: ApiSpan,
  ) {
    this.#span = span;
  }

  set(a: Attrs): void {
    this.#describe(() => this.#span.setAttributes(attributes(a)));
  }

  /**
   * Ends the span of a turn or a step. Of the error, only its kind is recorded. The provider can take
   * its time with it. So what the span is about has to be stored before.
   */
  end(status: Fate, err?: unknown): void {
    this.set({ status });
    if (status === "failed" || status === "unknown" || status === "lost") this.#fail(err);
    this.#end();
  }

  /** Ends the span of a client's call. */
  endCall(): void {
    this.#end();
  }

  /** Ends the span of a client's call that threw. It failed, unless the caller gave it up with its signal. */
  failCall(signal: AbortSignal, err: unknown): void {
    if (aborted(signal, err)) this.#describe(() => this.#span.setAttribute(keyError, "cancelled"));
    else this.#fail(err);
    this.#end();
  }

  #fail(err: unknown): void {
    this.#describe(() => {
      const code = errorType(toError(err)); // it can be one that breaks when it is read
      this.#span.setStatus({ code: SpanStatusCode.ERROR, message: code });
      this.#span.setAttribute(keyError, code);
    });
  }

  #describe(add: () => void): void {
    safely("describing a span", () => {
      if (this.#span.isRecording()) add();
    });
  }

  #end(): void {
    safely("ending a span", () => this.#span.end());
  }
}

/** The threads of all runners in the program that record with the same provider. */
interface Slots {
  held: number;
  max: number;
}

/**
 * What all copies of the SDK in a program share: npm can install more than one, for example in two
 * versions. So the shape of this must not change without another number in its name. The provider
 * asks for the numbers when it needs them. There is one entry for a provider and not one for a
 * runner or a copy, because OpenTelemetry keeps only the last number that it gets for a gauge.
 */
interface Shared {
  slotsOf: WeakMap<MeterProvider, Slots>;
  /** The threads of the runners that go by the global provider, and the entry that they are counted in. */
  global: Slots & { in?: Slots };
}
const shared = ((globalThis as { [key: symbol]: unknown })[Symbol.for("botcore.sdk.slots.1")] ??= {
  slotsOf: new WeakMap(),
  global: { held: 0, max: 0 },
}) as Shared;

interface Instruments {
  turns: Counter;
  reconnects: Counter;
  restarts: Counter;
}

/** Records what a runner or a client does. */
export class Telemetry {
  readonly #tracer: Tracer | undefined;
  readonly #meters: MeterProvider | undefined;
  #instruments: { from: MeterProvider; all: Instruments | undefined } | undefined;

  /** The global provider takes the place of one that is missing. A program can also set that one later. */
  constructor(tracers?: TracerProvider, meters?: MeterProvider) {
    this.#tracer = safely("making a tracer", () => (tracers ? tracers.getTracer(scopeName) : trace.getTracer(scopeName)));
    this.#meters = meters;
  }

  /** The instruments, made again if the program has set another global provider: unlike a tracer, they don't notice. */
  get #metrics(): Instruments | undefined {
    const from = this.#meters ?? metrics.getMeterProvider();
    if (this.#instruments?.from !== from) {
      const all = safely("making a counter", () => {
        const m = from.getMeter(scopeName);
        return {
          turns: m.createCounter("botcore_sdk_turns_total", {
            unit: "{turn}", description: "Runs of turns that ended on the runner, by how they did.", valueType,
          }),
          reconnects: m.createCounter("botcore_sdk_reconnects_total", {
            unit: "{reconnect}", description: "How often the runner's connection to botcore broke.", valueType,
          }),
          restarts: m.createCounter("botcore_sdk_stream_restarts_total", {
            unit: "{restart}", description: "How often the connection of a subscription broke.", valueType,
          }),
        };
      });
      this.#instruments = { from, all };
    }
    return this.#instruments.all;
  }

  /** Counts threads that the runner takes, or with a negative number gives up. */
  threadsHeld(n: number): void {
    this.#count({ held: n, max: 0 });
  }

  /** Counts the threads that a runner may hold: when it starts, and with a negative number when it stops. */
  threadsMax(n: number): void {
    this.#count({ held: 0, max: n });
  }

  /**
   * Has the global provider that is there now know the threads of all runners that go by it. A
   * program can set that one after it has started a runner, and nothing says when it does. So a
   * runner calls this now and then.
   */
  refresh(): void {
    this.#count({ held: 0, max: 0 });
  }

  #count(n: Slots): void {
    if (this.#meters) {
      add(slotsIn(this.#meters), n);
      return;
    }
    const { global } = shared;
    const to = slotsIn(metrics.getMeterProvider());
    if (global.in !== to) {
      add(global.in, { held: -global.held, max: -global.max });
      add(to, global);
      global.in = to;
    }
    add(global, n);
    add(to, n);
  }

  /** Counts a run of a turn, with the identifier of the runtime that came with it. */
  turnEnded(runtimeId: string | undefined, status: Fate): void {
    safely("counting", () => this.#metrics?.turns.add(1, { runtime_id: identifier("r", runtimeId) ?? unnamed, status }));
  }

  /** Counts a work stream that broke. */
  reconnect(): void {
    safely("counting", () => this.#metrics?.reconnects.add(1));
  }

  /** Counts a subscription's connection that broke. */
  restart(): void {
    safely("counting", () => this.#metrics?.restarts.add(1));
  }

  /**
   * Begins the span of one run of a turn, below the span that botcore stored with the turn. Without
   * such a one the span is the first of a new trace. A span that is active is the program's own, and
   * counts for nothing.
   */
  turn(stored: TraceContext | undefined, a: Attrs): Span {
    const from = stored && parseTraceparent(stored.parent);
    const parent = from && { ...from, isRemote: true, ...(stored.state && { traceState: createTraceState(stored.state) }) };
    const clean = untraced();
    const under = (parent ? trace.setSpanContext(clean, parent) : clean).setValue(turnKey, Symbol());
    return this.#start(under, turnSpan, a, SpanKind.INTERNAL);
  }

  /** Begins the span of a step, below the one in a context. */
  step(under: Context, name: StepSpan, a: Attrs): Span {
    return this.#start(under, name, a, SpanKind.INTERNAL);
  }

  /** Begins the span of a client's call, below the one in a context if there is one. */
  call(under: Context, name: CallSpan, a: Attrs): Span {
    return this.#start(under, name, a, SpanKind.CLIENT);
  }

  #start(under: Context, name: string, a: Attrs, kind: SpanKind): Span {
    const started =
      safely("starting a span", () => {
        const span = this.#tracer?.startSpan(name, { kind }, under);
        // Without a provider and a trace to pass on, the span is an empty one.
        return span && new Span(isSpanContextValid(span.spanContext()) ? trace.setSpan(under, span) : under, span);
      }) ?? new Span(under, trace.wrapSpanContext(INVALID_SPAN_CONTEXT));
    started.set(a);
    return started;
  }
}

/** The entry of a provider, which it is told of the first time. */
function slotsIn(provider: MeterProvider): Slots {
  let slots = shared.slotsOf.get(provider);
  if (!slots) {
    slots = { held: 0, max: 0 };
    shared.slotsOf.set(provider, slots);
    observe(provider, slots);
  }
  return slots;
}

function add(to: Slots | undefined, n: Slots): void {
  if (!to) return;
  to.held += n.held;
  to.max += n.max;
}

/** Makes gauges that can be added up, over runners and over programs. That is what OpenTelemetry has the up-down counter for. */
function observe(provider: MeterProvider, slots: Slots): void {
  safely("making a gauge", () => {
    const m = provider.getMeter(scopeName);
    m.createObservableUpDownCounter("botcore_sdk_threads_held", {
      unit: "{thread}", description: "Threads that the runner holds, those between turns included.", valueType,
    }).addCallback((to) => to.observe(slots.held));
    m.createObservableUpDownCounter("botcore_sdk_threads_max", { unit: "{thread}", description: "Threads that the runner holds at most.", valueType })
      .addCallback((to) => to.observe(slots.max));
  });
}

/** Has the identity of the turn that a context belongs to. The trace doesn't say it: several turns can be in one. */
const turnKey = createContextKey("botcore turn");

/** Names the span in a context, which can be of any provider's. */
const spanContext = (ctx: Context): SpanContext | undefined => safely("asking for a span's id", () => trace.getSpanContext(ctx));

/** The active context. It is empty if the program has set no context manager, as the SDK of OpenTelemetry does. */
export const active = (): Context => safely("asking for the active context", () => context.active()) ?? ROOT_CONTEXT;

/** The active context without its span. */
export const untraced = (): Context => trace.deleteSpan(active());

/** The active context, with the span that a header `traceparent` names unless it has one already. */
export function activeOr(traceparent: string): Context {
  const now = active();
  const span = spanContext(now) ? undefined : parseTraceparent(traceparent);
  return span ? trace.setSpanContext(now, { ...span, isRemote: true }) : now;
}

/** Runs fn with a context as the active one, also after what it awaits. */
export function within<T>(ctx: Context, fn: () => T): T {
  let came: { value: T } | { thrown: unknown } | undefined;
  // What fn throws doesn't go through the context manager, which can be anybody's and throw itself.
  const run = () => {
    try {
      came = { value: fn() };
    } catch (thrown) {
      came = { thrown };
    }
  };
  safely("changing the active context", () => context.with(ctx, run));
  if (!came) run();
  const what = came as unknown as { value: T } | { thrown: unknown };
  if ("thrown" in what) throw what.thrown;
  return what.value;
}

/**
 * The context for a call of a turn's: the active one, with a span of the turn. That is the span which
 * it has, if the context belongs to the same turn and the span to its trace. That is so if the runtime
 * has begun a span of its own there. Otherwise it is the turn's own.
 */
export function ofTurn(turn: Context): Context {
  const now = active();
  const id = turn.getValue(turnKey);
  if (now.getValue(turnKey) === id && spanContext(now)?.traceId === spanContext(turn)?.traceId) return now;
  const span = trace.getSpan(turn);
  return (span ? trace.setSpan(now, span) : trace.deleteSpan(now)).setValue(turnKey, id);
}

// How long a tracestate may be. The standard asks everybody to pass on that much, and botcore
// doesn't take more. The trace goes on without a longer one.
const maxTraceState = 512;

/** The headers that name the span in a context, or none. Every call with a span gets them from here. */
export function traceHeaders(ctx: Context): Record<string, string> {
  const span = spanContext(ctx);
  if (!span || !isSpanContextValid(span)) return {};
  // Only the flags that the standard has: sampled, and that the id is random.
  const flags = (span.traceFlags & 3).toString(16).padStart(2, "0");
  const state = safely("asking for a tracestate", () => span.traceState?.serialize()) ?? "";
  return {
    traceparent: `00-${span.traceId}-${span.spanId}-${flags}`,
    ...(state && state.length <= maxTraceState && { tracestate: state }),
  };
}
