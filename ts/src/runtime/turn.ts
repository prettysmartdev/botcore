import { createHash } from "node:crypto";

import {
  BotcoreError,
  decodeJSON,
  encodeJSON,
  errorText,
  findCause,
  hasCode,
  isPassing,
  isUnreachable,
  quote,
  Lifetime,
  shortError,
  sleep,
  toError,
} from "../core/index.js";
import type { Event, Log, Message } from "../core/index.js";
import { aborted, ofTurn, within } from "../wire/index.js";
import type { Assignment, Begin, Context, End, Fate, Held, Job, Outcome, Result, Span, StepSpan, Telemetry } from "../wire/index.js";
import type { Hold } from "./hold.js";
import { StepError } from "./runtime.js";
import type { CallOptions, Child, ChildResult, Effect, Question, StepFunction, Turn } from "./runtime.js";
import { newJob, StepRun, textLate } from "./step.js";

// How many events history asks for at a time. 0 leaves it to botcore.
const historyPage = 0;

/** Implements Turn. Every call it makes carries the thread's lease. */
export class TurnRun implements Turn {
  readonly id: string;
  readonly log: Log;
  // Ends when the turn has to stop.
  readonly #lifetime: Lifetime;
  readonly #hold: Hold;
  readonly #input: Message[];
  /** The steps that ran here. */
  readonly #began = new Set<string>();
  #result: { value: unknown } | undefined;
  readonly #jobs: Job[] = [];
  #jobFailure: Error | undefined; // the first job that couldn't be encoded
  #over = false;
  // A call gave up, and nobody knows whether botcore did what it asked for.
  #unanswered = false;
  /** conclude has decided that the turn has to run again. */
  dropped = false;
  readonly #telemetry: Telemetry;
  readonly #span: Span;
  /** What every span of the turn says. */
  readonly #about: { thread: string; turn: string; tenantId: string | undefined; runtimeId: string | undefined };
  // What became of the turn here, for the telemetry, and why.
  #status: Fate = "failed";
  #failure: unknown;

  /** What the turn runs under. It is no property of its own, so that a turn can still be written as JSON: it has a BigInt in it. */
  get hold(): Hold {
    return this.#hold;
  }

  constructor(hold: Hold, telemetry: Telemetry, { thread, turn: info }: Assignment) {
    this.id = info.id;
    this.#telemetry = telemetry;
    this.#about = { thread: thread.id, turn: info.id, tenantId: info.tenantId, runtimeId: info.runtimeId };
    this.#span = telemetry.turn(info.trace, { ...this.#about, attempt: info.attempt });
    this.#input = info.input;
    this.#hold = hold;
    this.log = hold.log.with({ turn: info.id });
    this.#lifetime = new Lifetime(hold.work.signal);
    hold.setTurn(info.id, this.#lifetime);
  }

  get signal(): AbortSignal {
    return this.#lifetime.signal;
  }

  get input(): Message[] {
    return this.#input.map((m) => ({ ...m }));
  }

  /** Tells the turn to stop, because the runner takes no new ones and this one has not begun. */
  unbegun(): void {
    if (this.#hold.taking.ended) this.#lifetime.end(this.#hold.taking.signal.reason);
  }

  /** Whether the turn ended here because it was told that the runner stops. */
  get stopped(): boolean {
    return this.#status === "stopped";
  }

  /** Has the span of the turn. */
  get context(): Context {
    return this.#span.context;
  }

  /** Runs fn with the span of the turn as the active one. */
  within<T>(fn: () => T): T {
    return within(this.context, fn);
  }

  /**
   * Ends the span of the turn, when nothing more happens with it here. So it lasts as long as the turn
   * was on this runner, and not while it is parked.
   */
  finish(): void {
    this.#span.end(this.#status, this.#failure);
    this.#telemetry.turnEnded(this.#about.runtimeId, this.#status);
  }

  /** Notes that the turn's end could not be stored. */
  unconfirmed(err: unknown): void {
    this.#ended(hasCode(err, "lease_lost") ? "lost" : "unknown", err);
  }

  /** Notes that botcore refused the turn's end and stored a failure instead. */
  refused(err: unknown): void {
    this.#ended("failed", this.#failure ?? err);
  }

  #ended(status: Fate, why?: unknown): void {
    this.#status = status;
    this.#failure = why;
  }

  setResult(value: unknown): void {
    this.#result = { value };
  }

  send(queue: string, kind: string, data?: unknown): void {
    try {
      this.#jobs.push(newJob(queue, kind, data));
    } catch (err) {
      this.#jobFailure ??= toError(err);
    }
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
    this.#lifetime.end(new Error("the turn is over"));

    if (hasCode(reason, "parked") || hasCode(err, "parked")) {
      this.log.debug("turn parked");
      this.hold.handedBack();
      this.#ended("parked");
      return undefined;
    }
    if (this.hold.owned.ended || hasCode(err, "lease_lost")) {
      this.log.warn("lease lost, dropping the turn");
      this.hold.loseLease();
      this.#ended("lost", leaseLost);
      return undefined;
    }
    if (!err) {
      const end = this.#done();
      return end.status === "failed" ? this.#failed(end) : end;
    }
    if (hasCode(reason, "cancelled")) {
      this.#ended("cancelled");
      return { turn: this.id, status: "cancelled" };
    }
    if (stopped) {
      this.log.info("runner is stopping, leaving the turn to another one");
      this.#ended("stopped");
      return undefined;
    }
    this.#ended("failed", err);
    return this.#failed({ turn: this.id, status: "failed", error: storedText(err) }, err);
  }

  /** Returns the end of a turn that failed, or undefined if botcore should not hear of it. */
  #failed(end: End, error: Error | string | undefined = end.error): End | undefined {
    const why = this.#noFailure();
    if (!why) {
      this.log.warn("turn failed", { error });
      return end;
    }
    this.log.warn(`dropping the turn, so that it runs again: ${why}`, { error });
    this.dropped = true;
    this.#ended("lost", leaseLost); // for the telemetry it didn't fail either
    return undefined;
  }

  /**
   * Says why a failure of the turn may only show that this runner was cut off or stood still,
   * whatever error the runtime has made of that. Then it mustn't be stored, as that is for good.
   * Without a reason it is empty.
   *
   * A turn that can't be replayed would only fail later, with less of a reason. So its failure is
   * stored.
   */
  #noFailure(): string {
    if (!this.hold.runtime.replay) return "";
    if (this.lapsed) return "the lease was not renewed in time";
    if (this.#unanswered) return "botcore gave no answer to one of its calls";
    return "";
  }

  /**
   * Whether what breaks in the turn now may have broken because the runner stood still, and the turn
   * can run again.
   */
  get lapsed(): boolean {
    return this.hold.runtime.replay && this.hold.lapsed;
  }

  #done(): End {
    const end: End = { turn: this.id, status: "done" };
    const wrong: string[] = [];
    let failure: unknown = this.#jobFailure;
    try {
      if (this.#result) end.result = encodeJSON(this.#result.value);
    } catch (thrown) {
      failure = thrown;
      wrong.push(`encoding the turn's result: ${errorText(toError(thrown))}`);
    }
    if (this.#jobFailure) wrong.push(errorText(this.#jobFailure));
    if (wrong.length > 0) {
      this.#ended("failed", failure);
      return { turn: this.id, status: "failed", error: wrong.join("\n") };
    }
    this.#ended("done");
    if (this.#jobs.length > 0) end.outbox = this.#jobs;
    return end;
  }

  async *history(after = 0, options?: CallOptions): AsyncGenerator<Event, void, undefined> {
    const lifetime = this.#bind(options);
    const ctx = ofTurn(this.context);
    try {
      for (;;) {
        lifetime.signal.throwIfAborted();
        const page = this.call(ctx, (calls) => calls.listEvents(lifetime.signal, this.hold.lease.thread, after, historyPage));
        const { events, lastSeq } = await page.catch((err: unknown) => {
          this.#limited(lifetime.signal, err);
          throw err;
        });
        for (const e of events) {
          yield e;
          after = e.seq;
        }
        if (events.length === 0 || after >= lastSeq) return;
      }
    } finally {
      lifetime.end(undefined);
    }
  }

  /** Returns a lifetime that ends when the caller says so, or when the turn has to stop. */
  #bind(options: CallOptions | undefined): Lifetime {
    return new Lifetime(this.signal, options?.signal);
  }

  /**
   * Makes a call under the lease, for the span in ctx, and acts on the errors that end the turn. One
   * that is final isn't made again when it gets no answer.
   */
  async call<T>(ctx: Context, fn: (calls: Held) => Promise<T>, final = true): Promise<T> {
    try {
      return await fn(this.hold.calls.under(ctx));
    } catch (err) {
      if (hasCode(err, "lease_lost")) this.hold.loseLease();
      else if (hasCode(err, "parked")) this.hold.park();
      else if (final && isPassing(err)) this.#unanswered = true;
      throw err;
    }
  }

  /**
   * Notes that a time limit of the runtime's own ended a call before botcore answered. That is no
   * answer either. Any other abort is something else: the runtime wanted the call no more. The signal
   * is the call's, and err what it threw. If the signal was over before that, there was no call.
   */
  #limited(signal: AbortSignal, err: unknown): void {
    const late = (e: unknown): e is Error => e instanceof Error && e.name === "TimeoutError";
    if (signal.aborted && !this.signal.aborted && err === signal.reason && findCause(err, late)) this.#unanswered = true;
  }

  /** Sends text to live readers. It is no call that counts, so its errors change nothing. */
  early(ctx: Context, signal: AbortSignal, key: string, offset: number, text: string): Promise<void> {
    return this.hold.calls.under(ctx).earlyText(signal, this.id, key, offset, text);
  }

  /**
   * Tells botcore that a step begins. again says that botcore has answered the same before, with
   * nothing but to wait.
   */
  async #begin(
    ctx: Context, signal: AbortSignal, key: string, step: Begin["step"], { rerun = false, again = false } = {},
  ): Promise<Outcome> {
    signal.throwIfAborted();
    try {
      return await this.call(ctx, (calls) => calls.beginStep(signal, { turn: this.id, key, step, rerun }));
    } catch (err) {
      if (!again) this.#limited(signal, err);
      throw err;
    }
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
        this.hold.park();
        throw new BotcoreError("parked", "the turn is parked");
      default:
        throw new BotcoreError("internal", `botcore gave an answer for step ${quote(key)} that this SDK can't handle`, "update the SDK");
    }
  }

  /** What became of a step that threw. Its signal ends with the turn's, or when the runtime gives the step up. */
  #fate(signal: AbortSignal, thrown: unknown): Fate {
    const err = toError(thrown); // what a step's function throws can break when it is read
    const reason: unknown = this.signal.reason;
    if (hasCode(err, "parked") || hasCode(reason, "parked")) return "parked";
    if (hasCode(err, "lease_lost") || this.hold.owned.ended) return "lost";
    if (hasCode(err, "outcome_unknown")) return "unknown";
    if (hasCode(reason, "cancelled")) return "cancelled";
    if (this.signal.aborted) return "stopped";
    return aborted(signal, thrown) ? "cancelled" : "failed";
  }

  /** Runs fn in the span of a step, below the active one if that is of this turn. fn returns what became of it too. */
  async #inSpan<T>(
    name: StepSpan, effect: Effect | undefined, signal: AbortSignal, fn: (span: Span) => Promise<{ value: T; status: Fate }>,
  ): Promise<T> {
    const about = { ...this.#about, ...(effect && { effect }) };
    const span = this.#telemetry.step(ofTurn(this.context), name, about);
    let came: { value: T; status: Fate };
    try {
      came = await fn(span);
    } catch (err) {
      span.end(this.#fate(signal, err), err);
      throw err;
    }
    span.end(came.status);
    return came.value;
  }

  /**
   * Begins a step whose work botcore does, and asks again for as long as botcore says
   * to wait. It returns the stored JSON, decoded.
   */
  async #await(key: string, step: Begin["step"], options: CallOptions | undefined): Promise<unknown> {
    const lifetime = this.#bind(options);
    try {
      return await this.#inSpan(step.kind, undefined, lifetime.signal, async (span) => {
        for (let again = false; ; again = true) {
          const o = await this.#begin(span.context, lifetime.signal, key, step, { again });
          if (o.decision !== "wait") return { value: decode(this.#settle(key, o)), status: "done" };
          await sleep(o.retryAfter > 0 ? o.retryAfter : 1_000, lifetime.signal);
        }
      });
    } finally {
      lifetime.end(undefined);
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
    const lifetime = this.#bind(options);
    try {
      return decode(await this.#inSpan("step", effect, lifetime.signal, (span) => this.#runStep(span, lifetime.signal, key, effect, fn)));
    } finally {
      lifetime.end(new Error("the step is over"));
    }
  }

  async #runStep(
    span: Span, signal: AbortSignal, key: string, effect: Effect, fn: StepFunction<unknown>,
  ): Promise<{ value: string; status: Fate }> {
    // Only here it is known whether this is a second run of the step or the answer to the
    // first call got lost.
    const o = await this.#begin(span.context, signal, key, { kind: "step", effect }, { rerun: this.#began.has(key) });
    if (o.decision !== "run") return { value: this.#settle(key, o), status: "replayed" };
    if (effect === "once" && this.#began.has(key)) throw outcomeUnknown(key);
    this.#began.add(key);
    span.set({ attempt: o.attempt });

    const step = new StepRun(this, span.context, key, o.attempt, signal, effect === "once");
    let result: unknown;
    try {
      try {
        result = await within(span.context, () => fn(step));
      } finally {
        await step.stop();
      }
    } catch (thrown) {
      throw await this.#stepFailed(step, thrown);
    }

    // From here on the work is done, so it is stored even if the turn was cancelled or
    // the runner began to stop meanwhile. A once step is stored as failed only if what came of it
    // can never be stored, so that a rerun hears that. Whatever passes is waited for, and what this
    // run is told is what every rerun hears.
    let value: string;
    try {
      value = step.encode(result);
    } catch (err) {
      throw step.once ? await this.#notStored(step, true, toError(err)) : err;
    }
    try {
      await step.flushLast();
    } catch (err) {
      // botcore said no, so asking again won't help.
      if (step.once && hasCode(err, "invalid")) throw await this.#notStored(step, false, refused(err));
      if (!step.once || (err !== textLate && !hasCode(err, "internal"))) throw this.#unstored(step, `storing the text of step ${quote(key)}`, err);
      // botcore can't store this text, or not in time. The result counts for more: without it, nobody
      // would know that the work was done.
      this.log.error("a step is stored without the last of its text", { step: key, error: err });
    }
    try {
      await this.#commit(step, { value });
    } catch (err) {
      if (step.once && hasCode(err, "invalid")) throw await this.#notStored(step, false, refused(err));
      throw this.#unstored(step, `storing the result of step ${quote(key)}`, err);
    }
    return { value, status: "done" };
  }

  /**
   * The error of a step whose work is done and whose outcome isn't known to be stored. For a once
   * step it says what a rerun hears: that the outcome is unknown. If the turn is over for this
   * runner, the error says that instead.
   */
  #unstored(step: StepRun, what: string, err: unknown): Error {
    const why = `${what}: ${errorText(toError(err))}`;
    if (!step.once || hasCode(err, "lease_lost") || hasCode(err, "parked") || this.hold.owned.ended) return new Error(why, { cause: err });
    const message = `the outcome of step ${quote(step.key)} could not be stored, so it is unknown: ${why}`;
    return new BotcoreError("outcome_unknown", message, "", { cause: err });
  }

  /** Stores the failure of a step if that is due, and returns the error to throw. */
  async #stepFailed(step: StepRun, thrown: unknown): Promise<unknown> {
    if (this.signal.aborted) {
      // The work was probably cut short. Whether it took effect isn't known, so nothing
      // is stored that says it failed.
      return toError(thrown).name === "AbortError" ? this.signal.reason : thrown;
    }
    if (!step.once) return thrown;
    if (this.lapsed) {
      // It was cut short too, in its own way. A rerun hears the same.
      const why = `step ${quote(step.key)} broke after its runner had stood still, so its outcome is unknown: ${errorText(toError(thrown))}`;
      return new BotcoreError("outcome_unknown", why, "", { cause: thrown });
    }
    return this.#storeFailure(step, true, toError(thrown));
  }

  /**
   * Stores the failure of a once step whose work was done, because what came of it can't be stored.
   * withText is as for #storeFailure.
   */
  async #notStored(step: StepRun, withText: boolean, failure: Error): Promise<Error> {
    if (this.lapsed) {
      // No failure is stored then. A rerun hears no more than that nobody knows.
      const why = `the work of step ${quote(step.key)} was done, but its runner had stood still and could not store the outcome: ${errorText(failure)}`;
      return new BotcoreError("outcome_unknown", why, "", { cause: failure });
    }
    return this.#storeFailure(step, withText, failure);
  }

  /**
   * Stores that a once step failed, so that every rerun gets the same error, and returns that
   * error. withText stores the rest of its text first.
   */
  async #storeFailure(step: StepRun, withText: boolean, failure: Error): Promise<Error> {
    if (withText) {
      try {
        await step.flushLast();
      } catch (err) {
        this.log.warn("storing the text of a failed step failed", { step: step.key, error: err });
      }
    }
    let message = storedText(failure);
    if (isUnreachable(failure)) {
      // Nobody else gets the error itself, with the address that was tried.
      const said = "a step failed because botcore couldn't be reached";
      try {
        this.log.warn(said, { step: step.key, error: failure });
      } catch {
        // The logger read more of the error than its text and its causes, and that broke. The
        // failure has to be stored anyway.
        this.log.warn(said, { step: step.key, error: errorText(failure) });
      }
    }
    try {
      try {
        await this.#commit(step, { error: message });
      } catch (err) {
        const short = shortError(message);
        if (!hasCode(err, "invalid") || short === message) throw err;
        await this.#commit(step, { error: (message = short) });
      }
    } catch (err) {
      return this.#unstored(step, `step ${quote(step.key)} failed (${message}), and storing that failed`, err);
    }
    return new StepError(step.key, message);
  }

  /**
   * Stores a finished step. The events, refs and jobs of a failed one are left out: they
   * describe work that did not come to its end.
   */
  #commit(step: StepRun, result: Result): Promise<void> {
    const added = "error" in result ? { events: [], refs: {}, outbox: [] } : { events: step.events, refs: step.refs, outbox: step.jobs };
    return this.call(step.context, (calls) => calls.commitStep(this.hold.owned.signal, { turn: this.id, key: step.key, result, ...added }, step.once));
  }
}

/** The stored text of an error that says that botcore couldn't be reached. The SDK for Go stores the same. */
const unreached = "can't reach botcore";

/**
 * The text of an error as it goes into a thread's log, where everyone who can read the thread sees
 * it. An error that says that botcore couldn't be reached names the address that was tried, which
 * is for the runner's own log, so only a fixed text is stored of it.
 */
function storedText(err: Error): string {
  return isUnreachable(err) ? unreached : errorText(err);
}

const leaseLost = new BotcoreError("lease_lost");

function outcomeUnknown(key: string): BotcoreError {
  return new BotcoreError("outcome_unknown", `step ${quote(key)} began earlier and never reported back, so its outcome is unknown`);
}

/** The failure of a step of which botcore refuses what came of it. */
function refused(err: unknown): Error {
  return new Error(`the work was done, but what came of it can't be stored: ${errorText(toError(err))}`, { cause: err });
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
