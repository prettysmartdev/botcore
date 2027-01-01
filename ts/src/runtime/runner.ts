import { randomUUID } from "node:crypto";

import {
  backoff,
  Bell,
  BotcoreError,
  defaultLogger,
  errorText,
  hasCode,
  Log,
  moment,
  now,
  onAbort,
  quote,
  Lifetime,
  shortError,
  sleep,
  timer,
  toError,
} from "../core/index.js";
import type { Logger, RuntimeInfo } from "../core/index.js";
import { checkURL, Conn, crashed, untraced, within } from "../wire/index.js";
import type { Accepted, Assignment, Deletion, End, Hello, LeaseState, MeterProvider, Offer, Ref, Save, TracerProvider } from "../wire/index.js";
import { Hold, makeRoom } from "./hold.js";
import type { Runtime, Session, Thread } from "./runtime.js";
import { TurnRun } from "./turn.js";

const defaultMaxThreads = 10;
const defaultIdleTimeout = 5 * 60_000;
const defaultPauseTimeout = 30_000;
const minReconnect = 100;
const maxReconnect = 5_000;
/** How long a stop may take before the runner says what it waits for. */
const quietStop = 2_000;

/** Says what a runner runs and which botcore it works for. All times are in milliseconds. */
export interface Config {
  /** botcore's base URL, such as "http://localhost:8080". */
  url: string;
  /** A runner token. */
  token: string;
  runtimes: Runtime[];
  /**
   * Stops the runner when it ends. Without one, the runner runs until botcore refuses
   * it.
   */
  signal?: AbortSignal;
  /**
   * How many threads the runner holds at once, those between turns included. So it is also the
   * most turns that run at a time. The default, also for 0, is 10. When it holds that many, it gives back the one that has been idle the longest, so
   * with 1 no instance stays open between turns.
   */
  maxThreads?: number;
  /**
   * How long the runner holds a thread after its last turn, with the instance open, before
   * it pauses the instance and gives the thread up. The default, also for 0, is 5
   * minutes. Below 0, it gives a thread up as soon as it has no turn to run.
   */
  idleTimeout?: number;
  /**
   * How long running turns may go on after the runner was told to stop, before they are told to
   * stop too. The runner takes no new turns meanwhile and gives its idle threads up at once. The
   * default, 0, tells them at once. A turn that is told to stop goes on from its journal on another
   * runner, or fails if its runtime can't replay. So set this for such a runtime, to longer than a
   * turn takes. Your platform has to wait for finishTimeout and pauseTimeout together.
   */
  finishTimeout?: number;
  /**
   * Bounds one pause and the storing of its refs. The default, also for 0, is 30 seconds. When the
   * runner stops, it waits this long at most, after finishTimeout, for its running turns to stop and all its
   * instances to pause, together. If your platform kills a process some time after asking
   * it to stop, use less than that.
   */
  pauseTimeout?: number;
  /**
   * Names this process. It must be new each time a runner starts, so leave it out for a
   * random one unless something needs to know it.
   */
  runnerId?: string;
  /** Where the runner logs. By default it writes to stderr. */
  logger?: Logger;
  /**
   * Makes the runner's spans. The default is the global one of OpenTelemetry, which records nothing
   * until the program sets another.
   *
   * Each run of a turn is a span "turn", in the trace of whoever submitted the turn, with a span
   * below it for each step. The turn's span is the active one while `runTurn` runs, and the step's
   * while a step's function does. So the spans of a model client that is instrumented are below the
   * step that called it. That takes a context manager, which the SDK of OpenTelemetry for Node sets.
   * No input, output or text of an error is in the runner's spans. aspec/devops/operations.md in the
   * repository lists them all.
   *
   * Nothing that a provider does changes what becomes of a turn, and one that throws is as if there
   * were none. But one that blocks holds up the whole process, so use one that sends in batches.
   */
  tracerProvider?: TracerProvider | undefined;
  /** Makes the runner's metrics. The default is the global one of OpenTelemetry. */
  meterProvider?: MeterProvider | undefined;
}

/**
 * Connects to botcore and runs the turns it sends, until `config.signal` ends. It
 * reconnects by itself when the connection breaks, and turns that are running carry on
 * meanwhile.
 *
 * When the signal ends, the runner takes no new turns. Those that run have
 * {@link Config.finishTimeout} to end by themselves, and are then told to stop. The runner pauses
 * its instances, stores their refs and gives its threads up, so that other runners can carry on
 * at once. Being stopped like that is no attempt that counts against a turn, up to 10 times.
 * `run` returns when that is done. After {@link Config.pauseTimeout} it gives up on what is left,
 * whose leases then run out by themselves. It does wait for the runtime's own code to return.
 *
 * It throws if the configuration is wrong, or if botcore refuses the runner in a way that
 * trying again won't change.
 *
 * ```ts
 * const stop = new AbortController();
 * process.once("SIGTERM", () => stop.abort());
 * await run({ url, token, runtimes: [agent], signal: stop.signal });
 * ```
 */
export async function run(config: Config): Promise<void> {
  const runner = new Runner(config);
  // The program may have started the runner in a span of its own, which none of the runner's work
  // belongs to.
  await within(untraced(), () => runner.run(config.signal));
}

const invalid = (message: string) => new BotcoreError("invalid", message);

/** Everything a runner knows. It ends with run. */
class Runner {
  readonly #conn: Conn;
  readonly #log: Log;
  readonly #hello: Hello;
  readonly #runtimes = new Map<string, Runtime>();
  readonly #idleTimeout: number;
  readonly #finishTimeout: number;
  readonly #pauseTimeout: number;

  // Ends when the runner stops, which then takes no new turns.
  readonly #running = new Lifetime();
  // Turns run under it. It ends finishTimeout after #running.
  readonly #turns = new Lifetime();
  // Outlives #running, for giving the threads up.
  readonly #grace = new Lifetime();
  // When #grace ends, once the runner stops.
  #stopBy = Infinity;
  readonly #tasks = new Set<Promise<void>>();
  // Tells the heartbeat loop that there is a new lease.
  readonly #newLease = new Bell();
  readonly #held = new Map<string, Hold>();
  // The deletions being handled, and their last takes.
  readonly #deleting = new Map<bigint, string>();

  constructor(config: Config) {
    const { url, token, runtimes, runnerId, logger = defaultLogger } = config;
    if (!url) throw invalid("the runner needs botcore's URL");
    checkURL(url);
    if (!runtimes?.length) throw invalid("the runner has no runtimes");
    // 0 is the default, as it is in the SDK for Go.
    for (const name of ["maxThreads", "idleTimeout", "finishTimeout", "pauseTimeout"] as const) {
      if (Number.isNaN(Number(config[name] ?? 0))) throw invalid(`${name} is not a number`);
    }
    const maxTurns = config.maxThreads || defaultMaxThreads;
    this.#idleTimeout = config.idleTimeout || defaultIdleTimeout;
    this.#finishTimeout = config.finishTimeout || 0;
    this.#pauseTimeout = config.pauseTimeout || defaultPauseTimeout;
    if (maxTurns < 0) throw invalid("maxThreads is negative");
    if (!Number.isInteger(maxTurns)) throw invalid("maxThreads is not a whole number");
    if (this.#finishTimeout < 0) throw invalid("finishTimeout is negative");
    if (this.#pauseTimeout < 0) throw invalid("pauseTimeout is negative");

    this.#hello = { runnerId: runnerId || randomUUID(), maxTurns, runtimes: [] };
    this.#log = new Log(logger, { runner: this.#hello.runnerId });
    for (const rt of runtimes) {
      if (!rt.name || this.#runtimes.has(rt.name)) {
        throw invalid(`runtime name ${JSON.stringify(rt.name)} is empty or used twice`);
      }
      this.#runtimes.set(rt.name, rt);
      const { replay = false, steer = false, park = false } = rt.capabilities ?? {};
      this.#hello.runtimes.push({ name: rt.name, version: rt.version ?? "", replay, steer, park });
    }
    this.#conn = new Conn({ url, token, tracerProvider: config.tracerProvider, meterProvider: config.meterProvider });
  }

  async run(signal: AbortSignal | undefined): Promise<void> {
    let late: NodeJS.Timeout | undefined;
    const stop = () => {
      if (this.#running.ended) return;
      const why = signal?.reason === crashed ? crashed : new Error("the runner is stopping");
      if (this.#finishTimeout === 0 || why === crashed) this.#turns.end(why);
      else late = timer(() => this.#turns.end(why), this.#finishTimeout);
      this.#running.end(why);
    };
    const undo = signal && onAbort(signal, stop);
    const beating = this.#heartbeats(this.#grace.signal);
    this.#conn.telemetry.threadsMax(this.#hello.maxTurns);
    try {
      await this.#connect(this.#running.signal);
    } finally {
      undo?.();
      stop();
      const done = (async () => {
        while (this.#tasks.size > 0) await Promise.all(this.#tasks);
      })();
      let undoLate = () => {};
      await Promise.race([done, new Promise<void>((resolve) => (undoLate = onAbort(this.#turns.signal, resolve)))]);
      undoLate();
      this.#stopBy = now() + this.#pauseTimeout;
      const limit = timer(() => this.#grace.end(outOfTime()), this.#pauseTimeout);
      // Without botcore that can take all of the time, and looks as if it hung.
      const patience = timer(
        () =>
          this.#log.info("still stopping: waiting until the turns have stopped and botcore has the threads back", {
            threads: this.#held.size,
            atMostMs: this.#pauseTimeout,
          }),
        quietStop,
      );
      await done;
      clearTimeout(patience);
      clearTimeout(limit);
      clearTimeout(late);
      // The leases are renewed until the last thread is given up.
      this.#grace.end(new Error("the runner has stopped"));
      await beating;
      this.#conn.telemetry.threadsMax(-this.#hello.maxTurns);
      this.#conn.close();
    }
  }

  /** Keeps a work stream open until the signal ends. */
  async #connect(signal: AbortSignal): Promise<void> {
    for (let attempt = 0; !signal.aborted; attempt++) {
      let opened = false;
      try {
        await this.#conn.work(signal, this.#hello, {
          opened: () => {
            attempt = 0;
            opened = true;
            this.#log.info("connected to botcore", { runtimes: this.#hello.runtimes.map((r) => r.name) });
          },
          offer: (o) => this.#offered(o),
          cancel: (thread, turn) => this.#held.get(thread)?.cancelTurn(turn),
          wake: (thread) => this.#held.get(thread)?.woke(),
          deleted: (d) => this.#deleted(d),
        });
      } catch (err) {
        if (signal.aborted) return;
        if (hasCode(err, "denied") || hasCode(err, "unsupported_version") || hasCode(err, "invalid")) {
          this.#turns.end(new Error("the runner is stopping")); // it would refuse what they store too
          throw new Error(`botcore refused the runner: ${errorText(toError(err))}`, { cause: err });
        }
        if (opened) this.#conn.telemetry.reconnect();
        this.#log.warn("connection to botcore broke, reconnecting", { error: err });
        await sleep(backoff(attempt, minReconnect, maxReconnect), signal).catch(() => {});
      }
    }
  }

  /** Starts a task that the runner waits for before it returns. The task must not throw. */
  #go(task: () => Promise<void>): void {
    const running = task()
      .catch((err: unknown) => this.#log.error("a fault in the SDK", { error: err }))
      .finally(() => this.#tasks.delete(running));
    this.#tasks.add(running);
  }

  /** What is kept of pauseTimeout for what must still be stored at the end. */
  get #margin(): number {
    return Math.min(5_000, this.#pauseTimeout / 5);
  }

  /**
   * Takes on a thread, and accepts and runs its turns. A turn of a runtime that isn't here is not
   * accepted, so it counts no attempt. The thread goes back at once then, for another runner.
   * botcore counts the slots, and it can know of a free one before this runner does. So an offer is
   * taken however many threads are held.
   */
  #offered(o: Offer): void {
    const log = this.#log.with({ thread: o.lease.thread, epoch: Number(o.lease.epoch) });
    if (o.ttl <= 0) {
      log.error("ignored an offer without a lease length");
      return;
    }
    const old = this.#held.get(o.lease.thread);
    if (old && old.lease.epoch >= o.lease.epoch) {
      log.warn("ignored an offer that is not newer than the lease held");
      return;
    }
    const runtime = this.#hello.runtimes.find((r) => r.name === o.runtime);
    const h = new Hold(this.#running.signal, this.#turns.signal, this.#grace.signal, this.#conn, o, runtime ?? noRuntime, log, this.#margin);
    if (old) {
      // A newer epoch means that the older one is over.
      old.loseLease();
      h.before = old.closed;
    }
    this.#held.set(o.lease.thread, h);
    this.#conn.telemetry.threadsHeld(1);
    this.#newLease.ring();
    this.#makeRoom();
    if (!runtime) {
      log.error("this runner doesn't have the thread's runtime, giving the thread back", { turn: o.turn, runtime: o.runtime });
    }
    this.#go(async () => {
      try {
        await this.#serve(h, runtime && o);
      } finally {
        h.release();
        this.#conn.telemetry.threadsHeld(-1);
        if (this.#held.get(h.lease.thread) === h) this.#held.delete(h.lease.thread);
      }
    });
  }

  #makeRoom(): void {
    makeRoom(this.#held.values(), this.#hello.maxTurns);
  }

  /**
   * Runs a thread's turns, one after the other, and keeps the instance open between them,
   * until the thread is given up or lost. Without an offer, it only gives the thread up.
   */
  async #serve(h: Hold, offer: Offer | undefined): Promise<void> {
    let session: Session | undefined;
    // A turn that botcore may have started and that runTurn was not called for.
    let unstarted = "";
    // The turn that ran here until it was told to stop.
    let stopped = "";
    try {
      // A runner that is stopping accepts nothing any more.
      while (offer && !h.taking.ended) {
        unstarted = offer.turn;
        const got = await this.#accept(h, offer);
        if (!got) break; // nobody knows whether it started
        const a = got.assignment;
        unstarted = a?.turn.id ?? "";
        if (h.taking.ended) break;
        offer = got.offer;
        if (a) {
          const ran = await this.#turn(h, session, a);
          ({ session, unstarted, stopped, offer } = ran);
          if (!ran.stay) break;
        }
        if (!offer && session) offer = await this.#idle(h);
      }
      await this.#giveUp(h, session, unstarted, stopped);
    } finally {
      if (session) await this.#close(h, session);
    }
  }

  /**
   * Tells botcore that an offered turn will run here, which starts it. It returns undefined if the
   * thread has to be given up, or is lost. The turn may have started then all the same.
   *
   * Until botcore answers, nothing of the turn runs here. So this goes on for as long as botcore
   * doesn't say that the thread is lost, or until the runner stops.
   */
  async #accept(h: Hold, offer: Offer): Promise<Accepted | undefined> {
    h.unrely();
    h.setAccepting(offer.turn);
    try {
      const got = await h.calls.acceptTurn(h.taking.signal, offer.turn, h.runtime);
      if (got.assignment) h.accepted(got.sent, got.assignment.ttl);
      return got;
    } catch (err) {
      if (hasCode(err, "lease_lost")) {
        h.log.info("the offered turn is not this runner's any more", { turn: offer.turn });
        h.loseLease();
      } else if (!h.taking.ended) {
        h.log.error("botcore refused to start the turn that it offered, letting go of the thread", { turn: offer.turn, error: err });
      }
      return undefined;
    }
  }

  /**
   * Runs one turn, on session or on a new instance if there is none. It returns the
   * instance, the next turn if botcore offered one, and whether the thread can stay here
   * without one. unstarted is this turn's id if the runner stopped before runTurn was called
   * for it, and stopped if it was told to stop because the runner stops. Otherwise they are empty.
   */
  async #turn(
    h: Hold,
    session: Session | undefined,
    a: Assignment,
  ): Promise<{ session: Session | undefined; offer?: Offer | undefined; unstarted: string; stopped: string; stay: boolean }> {
    const turn = new TurnRun(h, this.#conn.telemetry, a);
    try {
      return await this.#runTurn(h, session, turn, a);
    } finally {
      turn.finish();
    }
  }

  async #runTurn(
    h: Hold,
    session: Session | undefined,
    turn: TurnRun,
    a: Assignment,
  ): Promise<{ session: Session | undefined; offer?: Offer | undefined; unstarted: string; stopped: string; stay: boolean }> {
    let unstarted = a.turn.id;
    const err = await guard(async () => {
      turn.unbegun();
      turn.signal.throwIfAborted(); // a cancel can come before the turn does
      session ??= await this.#open(h, turn, a);
      turn.unbegun();
      turn.signal.throwIfAborted();
      unstarted = "";
      await turn.within(() => session!.runTurn(turn));
    });
    // From here on nothing runs. A result can still be stored after the lease has run out, as long
    // as nobody else has the thread, and only botcore knows that.
    h.unrely();
    const end = turn.conclude(err);
    if (turn.dropped) {
      await this.#handBack(h, session);
      return { session: undefined, unstarted: "", stopped: "", stay: false };
    }
    if (!end) return { session, unstarted, stopped: turn.stopped && !unstarted ? a.turn.id : "", stay: false };
    try {
      return { session, offer: await this.#end(h, turn, end), unstarted: "", stopped: "", stay: true };
    } catch (err) {
      turn.unconfirmed(err);
      if (hasCode(err, "lease_lost") || hasCode(h.owned.signal.reason, "lease_lost")) {
        h.loseLease();
        turn.log.warn("the thread was lost before the end of the turn was stored", { error: err });
      } else if (h.owned.ended) {
        // Nothing is given up: a try that is still on its way can only win while the lease stands.
        turn.log.error("the runner stopped before botcore confirmed the end of the turn, so its result may not be stored", { error: err });
      } else {
        turn.log.error("botcore refused the end of the turn, so its result is not stored, letting go of the thread", { error: err });
      }
      return { session, unstarted: "", stopped: "", stay: false };
    }
  }

  /**
   * Waits until the thread has a turn to run, and returns its offer. It returns undefined if the
   * thread should be given up instead, or is lost.
   */
  async #idle(h: Hold): Promise<Offer | undefined> {
    if (this.#idleTimeout < 0) return undefined;
    h.rely();
    const since = now();
    const until = since + this.#idleTimeout;
    let again = Infinity;
    let failures = 0;
    for (;;) {
      h.rest(since);
      this.#makeRoom();
      // makeRoom can change the phase, which the compiler doesn't see.
      const leaving = () => h.phase !== "idle";
      while (!leaving() && !h.waiting && now() < Math.min(until, again)) {
        if ((await h.news.wait(h.taking.signal, Math.min(until, again) - now())) === "ended") return undefined;
      }
      if (h.taking.ended) return undefined;
      if (leaving()) {
        h.log.debug("the runner is full, giving the idle thread back");
        return undefined;
      }
      if (!h.waiting && now() >= until) return undefined;
      h.resume();
      again = Infinity;
      try {
        // It starts nothing, so a runner that stops doesn't have to wait for the answer.
        const offer = await h.calls.nextTurn(h.taking.signal, h.runtime);
        failures = 0;
        if (offer) return offer;
      } catch (err) {
        if (hasCode(err, "lease_lost")) {
          h.loseLease();
          return undefined;
        }
        if (h.taking.ended) return undefined;
        // The turn that woke this hold still waits, and only a heartbeat would say so again.
        h.log.warn("asking for the next turn failed", { error: err });
        again = now() + backoff(failures++, minReconnect, maxReconnect);
      }
    }
  }

  /**
   * Pauses the instance, if there is one, and hands the thread back with the refs, and with a
   * turn that never began here or that was told to stop, if there is one. It does nothing
   * if the thread is not this runner's any more.
   */
  async #giveUp(h: Hold, session: Session | undefined, unstarted: string, stopped: string): Promise<void> {
    if (!h.depart()) return;
    const until = Math.min(now() + this.#pauseTimeout, this.#stopBy);
    // Without this, a pause that never returns would hold the thread forever.
    const limit = timer(() => h.owned.end(outOfTime()), until - now());
    try {
      // The rest of the time is for storing the refs.
      h.rely();
      const refs = await this.#pause(h, session, until - this.#margin);
      if (h.owned.ended) {
        h.log.warn("the thread was lost before it could be given up", { error: h.owned.signal.reason });
        return;
      }
      h.unrely();
      h.handedBack();
      if (unstarted) h.log.info("handing back a turn that never began", { turn: unstarted });
      await this.#release(h, { refs, release: true, unstarted, ...(stopped && { stopped }) });
    } finally {
      clearTimeout(limit);
    }
  }

  /**
   * Closes the instance, if there is one, and gives a thread up whose turn has to run again. The
   * turn's attempt counts, or one that breaks each time would never end. There is no pause: the
   * thread may be somebody else's by now, and botcore can't refuse what a pause does. If botcore
   * isn't told, the lease has to run out.
   */
  async #handBack(h: Hold, session: Session | undefined): Promise<void> {
    h.handedBack(); // from now on, a close that never settles doesn't hold the thread
    if (session) await this.#close(h, session);
    await this.#release(h, { refs: {}, release: true, unstarted: "" });
  }

  async #release(h: Hold, save: Save): Promise<void> {
    try {
      try {
        await h.calls.saveRefs(h.owned.signal, save);
      } catch (err) {
        if (!hasCode(err, "invalid") || Object.keys(save.refs).length === 0) throw err;
        h.log.error("botcore refused the refs from pause, giving the thread up without them", { error: err });
        await h.calls.saveRefs(h.owned.signal, { ...save, refs: {} });
      }
    } catch (err) {
      // lease_lost means that it was lost before, or that an earlier try got through.
      if (hasCode(err, "lease_lost")) h.log.info("the thread was given up or taken already");
      else h.log.warn("giving the thread up failed, its lease has to run out", { error: err });
    }
  }

  /** Returns the refs of a paused instance, or none if it can't be paused. */
  async #pause(h: Hold, session: Session | undefined, until: number): Promise<Record<string, string>> {
    if (!session?.pause) return {};
    const lifetime = new Lifetime(h.owned.signal);
    const limit = timer(() => lifetime.end(new Error("the time to pause is over")), until - now());
    let refs: Record<string, string> = {};
    const err = await guard(async () => {
      lifetime.signal.throwIfAborted();
      refs = { ...(await session.pause!(lifetime.signal)) };
      for (const [key, value] of Object.entries(refs)) {
        if (typeof value !== "string") throw invalid(`the value of ref ${JSON.stringify(key)} is not a string`);
      }
    });
    clearTimeout(limit);
    lifetime.end(new Error("the pause is over"));
    if (!err) return refs;
    h.log.warn("pausing the instance failed, so its refs stay as they were", { error: err });
    return {};
  }

  async #close(h: Hold, session: Session): Promise<void> {
    const err = await guard(() => session.close?.());
    if (err) h.log.warn("closing the instance failed", { error: err });
  }

  async #open(h: Hold, turn: TurnRun, a: Assignment): Promise<Session> {
    const rt = this.#runtimes.get(a.thread.runtime);
    if (!rt) throw new Error(`this runner has no runtime ${quote(a.thread.runtime)}`);
    await this.#awaitClosed(turn.signal, h.before, h.log);

    // The instance outlives the turn and, for its pause, the runner's own signal. But the
    // turn's end also ends an open that is still going on.
    const lifetime = new Lifetime(h.owned.signal);
    const cut = () => lifetime.end(turn.signal.reason);
    turn.signal.addEventListener("abort", cut);
    if (turn.signal.aborted) cut();
    const th = toThread(a.thread.id, a.thread.scope, a.thread.refs, a.thread.lastSeq, Number(a.lease.epoch), a.ttl);
    let session: Session | undefined;
    const err = await guard(async () => {
      session = await rt.open(th, lifetime.signal);
      if (!session) throw new Error("the runtime returned no session");
    });
    turn.signal.removeEventListener("abort", cut);
    if (err) {
      lifetime.end(err);
      throw new Error(`opening the instance: ${errorText(err)}`, { cause: err });
    }
    if (turn.signal.aborted) {
      // The signal it was opened with is over, so it is of no use.
      await this.#close(h, session!);
      throw turn.signal.reason;
    }
    return session!;
  }

  /**
   * Waits for an earlier instance of the same thread to close, so that a runtime doesn't have
   * two at once here. An instance that never closes doesn't block the thread for good.
   */
  async #awaitClosed(signal: AbortSignal, closed: Promise<void> | undefined, log: Log): Promise<void> {
    if (!closed) return;
    const limit = new Lifetime(signal);
    const late = sleep(this.#pauseTimeout, limit.signal).then(
      () => log.warn("an earlier instance of the thread is still not closed, carrying on without waiting"),
      () => {},
    );
    await Promise.race([closed, late]);
    limit.end(undefined);
  }

  /** Handles the notice that a thread was deleted. */
  #deleted(d: Deletion): void {
    const log = this.#log.with({ thread: d.thread, runtime: d.runtime });
    const held = this.#held.get(d.thread);
    held?.loseLease();
    const rt = this.#runtimes.get(d.runtime);
    if (!rt) {
      log.error("ignored the notice of a deleted thread, whose runtime this runner doesn't have");
      return;
    }
    // botcore sends the notice again if it hears nothing for a while, and then it
    // wants the last one confirmed.
    const again = this.#deleting.has(d.id);
    this.#deleting.set(d.id, d.take);
    if (again) return;
    this.#go(async () => {
      try {
        const signal = this.#running.signal;
        await this.#awaitClosed(signal, held?.closed, log);
        const err = await guard(async () => {
          if (!rt.deleted) return;
          signal.throwIfAborted();
          await rt.deleted(toThread(d.thread, d.scope, d.refs, 0, 0, 0), signal);
        });
        if (err) {
          log.warn("cleaning up after a deleted thread failed, botcore will ask again", { error: err });
          return;
        }
        for (let take: string | undefined; take !== this.#deleting.get(d.id); ) {
          take = this.#deleting.get(d.id)!;
          await this.#conn.deletionDone(this.#grace.signal, this.#hello.runnerId, d.id, take);
        }
      } catch (err) {
        log.warn("confirming a deletion failed, botcore will ask again", { error: err });
      } finally {
        this.#deleting.delete(d.id);
      }
    });
  }

  /** Ends a turn and returns the offer of the next one, if there is one. */
  async #end(h: Hold, turn: TurnRun, end: End): Promise<Offer | undefined> {
    const calls = h.calls.under(turn.context);
    try {
      return await calls.endTurn(h.owned.signal, end);
    } catch (err) {
      if (!hasCode(err, "invalid") || end.status === "cancelled") throw err;
      // botcore won't store this result, one of the jobs or the error, for example because of a
      // zero character or its size. The turn can still end, with the reason. Otherwise it would
      // run again, only to end the same way.
      const why = end.status === "done" ? `storing the turn's result: ${errorText(toError(err))}` : (end.error ?? "");
      const offer = await calls.endTurn(h.owned.signal, { turn: end.turn, status: "failed", error: shortError(why) });
      turn.refused(err);
      return offer;
    }
  }

  /**
   * Renews all leases together, three times per lease length, until the signal ends. If one
   * could not be extended, it tries again after a quarter of the usual time: with a whole one,
   * the self-stop would come first.
   */
  async #heartbeats(signal: AbortSignal): Promise<void> {
    let last = now();
    while (!signal.aborted) {
      const { holds, every } = this.#renewable();
      if (holds.length === 0) {
        await this.#newLease.wait(signal, Infinity);
        last = now();
        continue;
      }
      if ((await this.#newLease.wait(signal, last + every - now())) !== "due" || now() < last + every) continue;
      // Read again: the wait may have been long.
      const due = this.#renewable();
      if (due.holds.length === 0) continue;
      last = now();
      if (!(await this.#beat(signal, due.holds, due.every))) last -= (due.every * 3) / 4;
    }
  }

  #renewable(): { holds: Hold[]; every: number } {
    const holds = [...this.#held.values()].filter((h) => h.renewable);
    return { holds, every: Math.min(...holds.map((h) => h.ttl / 3)) };
  }

  /**
   * Sends one heartbeat. It reports false if a lease stands that was not extended and that something
   * here relies on.
   */
  async #beat(signal: AbortSignal, holds: Hold[], limit: number): Promise<boolean> {
    const sent = moment();
    let states: Map<string, LeaseState>;
    try {
      const leases = holds.map((h) => h.lease);
      const answer = await this.#conn.heartbeat(signal, limit, this.#hello.runnerId, leases);
      states = new Map(answer.map((s) => [s.thread, s]));
    } catch (err) {
      if (!signal.aborted) this.#log.warn("heartbeat failed", { error: err });
      return true;
    }
    let extended = true;
    for (const h of holds) {
      const s = states.get(h.lease.thread);
      if (!s) {
        // Nothing says it was renewed, so don't count on it.
        h.log.warn("heartbeat answer left out the lease");
      } else if (s.lost) {
        // If the thread was given up while the heartbeat was on its way, this is no news, and
        // must not cut the last call short.
        if (h.renewable) h.loseLease();
      } else {
        if (!s.notRenewed) {
          h.renewed(sent);
        } else if (h.relied) {
          h.log.warn("the lease was not extended, because something else is writing to the thread or a turn has waited for too long");
          extended = false;
        }
        h.cancelTurn(s.cancelled);
        if (s.waiting) h.woke();
      }
    }
    return extended;
  }
}

const noRuntime: RuntimeInfo = { name: "", version: "", replay: false, steer: false, park: false };

/** The reason why a runner stops what it still does for a thread after pauseTimeout. */
function outOfTime(): Error {
  return new Error("the runner ran out of time to give the thread up");
}

function toThread(id: string, scope: string[], refs: Record<string, Ref>, lastSeq: number, epoch: number, leaseTtl: number): Thread {
  return { id, scope, refs, lastSeq, epoch, leaseTtl };
}

/** Calls the runtime's code and returns what it throws, if it does. */
async function guard(fn: () => Promise<void> | void): Promise<Error | undefined> {
  try {
    await fn();
    return undefined;
  } catch (thrown) {
    return toError(thrown);
  }
}
