import type { Event, Message } from "../core/index.js";
import type { Step } from "./step.js";

/** What a runtime declares it can do. botcore falls back where one is not set. */
export interface Capabilities {
  /**
   * A turn that lost its runner can run again from the top, because a rerun asks for
   * the same steps. Without it, such a turn fails.
   */
  replay?: boolean;
  /**
   * Input can reach a running turn. Without it, input that arrives during a turn
   * waits for the next one.
   */
  steer?: boolean;
  /**
   * A turn can stop at a question or a join and resume later, anywhere. Without it,
   * the turn holds its runner while it waits.
   */
  park?: boolean;
}

/** Knows how to run one kind of agent. */
export interface Runtime {
  /** What threads refer to the runtime by. */
  readonly name: string;
  /** A crashed or parked turn resumes only on the version that started it. */
  readonly version?: string;
  readonly capabilities: Capabilities;
  /**
   * Creates the instance for a thread, or restores it from `thread.refs`. If it
   * throws, the turn fails with the error.
   *
   * The signal lasts until `close` has returned, so processes and connections of the
   * instance can depend on it. It ends earlier if the lease is lost, or if the turn
   * has to stop before `open` has returned.
   */
  open(thread: Thread, signal: AbortSignal): Promise<Session> | Session;
  /**
   * Optional. Called after a thread of the runtime was deleted, with the thread's last
   * refs, so the runtime can clean up what it owns. It runs on any runner that offers
   * the runtime, and can run more than once for the same thread: botcore repeats the
   * notice until one call succeeds. If the runner still had an instance of the thread,
   * it was closed first. `thread.lastSeq`, `thread.epoch` and `thread.leaseTtl`
   * are 0. The signal ends when the runner stops.
   */
  deleted?(thread: Thread, signal: AbortSignal): Promise<void> | void;
}

/**
 * The live instance for one thread. botcore runs one turn at a time on it.
 *
 * It stays open between turns for as long as the runner holds the thread, also after
 * a turn that failed. A session that can be left broken by a turn, for example because
 * its process died, has to notice and repair that at the start of the next `runTurn`.
 * A runner closes one instance of a thread before it opens another, unless `close`
 * takes longer than {@link Config.pauseTimeout}.
 */
export interface Session {
  /**
   * Runs one turn. Returning means that the turn is done, and throwing that it failed,
   * except for the errors below. If the runner stood still for too long to keep the
   * thread, or a call on `turn` gave up because botcore couldn't be reached, no failure is
   * stored: the turn runs again, whatever the error. A time limit of the runtime's own that
   * ends such a call counts too: an `AbortSignal.timeout`, or an abort whose reason has the name
   * `TimeoutError` or an error of that name as its `cause`. A signal says no more than its reason,
   * so a limit made by hand with any other reason is taken for a cancel. If the limit is over
   * before the call, or the abort has another reason, that is the turn's own failure. Work that
   * blocks the event loop counts as standing still. A turn of a runtime that can't replay fails
   * all the same.
   *
   * It is better to wait for the turn's steps before returning or throwing: `Promise.all` doesn't
   * if one of them fails. If the turn runs again, it does so at once, and the function of a `pure`
   * or `idempotent` step that goes on after its signal has ended can overlap with the next run
   * of it.
   *
   * `turn.signal` ends when the turn has to stop, and its reason says why: an error
   * with the code `cancelled` or `lease_lost`, or that the runner is stopping. Throw
   * then, unless the turn was in fact finished.
   *
   * If a call on `turn` throws an error with the code `parked`, let it out. The turn
   * runs again, from the top and maybe on another runner, when what it waits for has
   * arrived.
   */
  runTurn(turn: Turn): Promise<void> | void;
  /**
   * Optional. The runner calls it before it lets go of a thread that has no turn
   * running: when the thread has been idle for {@link Config.idleTimeout}, when the
   * runner is full and gives an idle thread back, and when the runner stops. In the
   * last case a turn that was running has been told to stop, and its `runTurn` has
   * returned. The refs it returns are stored under the lease, and the next `open`, on
   * any runner, gets them in `thread.refs`. If it throws, the refs stay as they were.
   * `close` follows in every case.
   *
   * The signal ends in time to store the refs before {@link Config.pauseTimeout} is
   * over.
   *
   * `pause` is not called after a crash, when the lease is lost, or when a turn parks:
   * the refs from the last commit stand then. A runtime that needs fresher ones calls
   * {@link Step.setRef} during the turn.
   */
  pause?(signal: AbortSignal): Promise<Record<string, string> | void> | Record<string, string> | void;
  /**
   * Optional. Frees the instance. It is called once, when the runner lets go of the
   * thread for whatever reason.
   */
  close?(): Promise<void> | void;
}

/** What a runtime needs to open an instance. */
export interface Thread {
  id: string;
  /** The thread's ordered path of tenancy tiers. The first one is the tenant. */
  scope: string[];
  /** The bot's refs, overlaid with the thread's own. */
  refs: Record<string, Ref>;
  /** Where the thread's log ends now. */
  lastSeq: number;
  /**
   * Rises with each owner of the thread. Something outside botcore, such as a sandbox,
   * can use it to refuse an older owner.
   */
  epoch: number;
  /**
   * How long botcore's lease on the thread lasts if the runner doesn't renew it, in
   * milliseconds. The runner does so by itself. 0 means unknown.
   */
  leaseTtl: number;
}

/** An opaque value a runtime saved, and the log position it was committed at. */
export interface Ref {
  value: string;
  seq: number;
}

/**
 * What a step does to the world, and so what botcore does when the step was
 * interrupted and the turn runs again. Declare the strictest one that is true.
 *
 * - `pure`: the step can be repeated freely.
 * - `idempotent`: the step can be repeated if it sends the same key, for which there
 *   is {@link Step.idempotencyKey}.
 * - `once`: the step must never be repeated. If it was interrupted, a rerun gets an
 *   error with the code `outcome_unknown`.
 */
export type Effect = "pure" | "idempotent" | "once";

/** Does the work of a step. Its result is stored as JSON. */
export type StepFunction<T> = (step: Step) => Promise<T> | T;

/** Options of the calls on a {@link Turn}. */
export interface CallOptions {
  /** Ends the call early. The end of the turn does so in any case. */
  signal?: AbortSignal;
}

/**
 * All a runtime can touch while it runs a turn.
 *
 * `step`, `ask`, `spawn`, `join` and `steer` are journaled: a rerun of the turn gets
 * the stored result of those that finished. That is why each takes a key, which must be
 * unique in the turn and the same on every run. Keys that start with "join/" are used by
 * `join`.
 *
 * The runner renews its leases on Node's event loop. Code that keeps the loop busy for
 * long, more than some seconds, loses the thread: move it to a worker.
 */
export interface Turn {
  readonly id: string;
  /** What was sent to the thread for this turn. */
  readonly input: Message[];
  /** Ends when the turn has to stop. The reason says why. */
  readonly signal: AbortSignal;
  /**
   * Reads the thread's log from after the given number up to where it ends now. The
   * default is 0, the start.
   */
  history(after?: number, options?: CallOptions): AsyncIterable<Event>;
  /**
   * Runs fn and stores its result, or returns the result stored by an earlier run
   * without calling fn.
   *
   * The result has to be JSON, and what `step` returns is always what JSON kept of it: a
   * Date comes back as a string, and a missing result as null. An integer beyond
   * Number.MAX_SAFE_INTEGER comes back as a bigint, and a bigint within it as a number.
   *
   * If fn throws, a `once` step stores the failure, so that every rerun fails in the same
   * way, and throws it as a {@link StepError}. For the other effects nothing is stored,
   * and `step` throws fn's own error.
   *
   * botcore can't store everything that JSON allows: a string must not have a zero
   * character. If it refuses what fn returned or added, text included, or if that can't be
   * encoded, the step fails. A `once` step stores that failure too, because its work was done.
   * Once that work is done, `step` waits until botcore has stored the outcome or refused it, or the
   * thread is lost, also if the signal ends or the turn is cancelled. The text waits for a minute at
   * most, and for a few seconds if the turn has to stop. After that the step is stored without the end
   * of its text.
   *
   * It throws an error with the code `outcome_unknown` if the step is a `once` step that
   * began earlier and never reported back, or if fn threw after the runner stood still for too
   * long to keep the thread. Then nothing is stored.
   */
  step<T>(key: string, effect: Effect, fn: StepFunction<T>, options?: CallOptions): Promise<T>;
  /**
   * Puts a question to the thread's clients and returns the answer, which is any JSON. It
   * throws an error with the code `parked` if the turn stops to wait for it: let that out
   * of `runTurn`. If the runtime can't park, `ask` waits instead, and throws a
   * {@link StepError} when botcore's limit for that has passed without an answer.
   */
  ask<T = unknown>(key: string, question: Question, options?: CallOptions): Promise<T>;
  /**
   * Starts a child thread and returns its id. It doesn't wait for it. It throws an error with
   * the code `denied` if the runner's token doesn't allow the child's runtime, and with
   * `limit_exceeded` if the tree is at one of its limits. That is stored: a rerun of the
   * turn gets it again for the same key, even if there is room by then. To try again, use a
   * new key.
   */
  spawn(key: string, child: Child, options?: CallOptions): Promise<string>;
  /**
   * Waits until the child threads have finished and returns a result for each. It needs a
   * runtime that can park, and fails with the code `invalid` otherwise: a turn that can't
   * park gets each child's result as the input of a new turn, with the role "child".
   */
  join(threads: string[], options?: CallOptions): Promise<ChildResult[]>;
  /**
   * Returns the input that was sent to this turn as steer since the last call, oldest
   * first. It is journaled, so a rerun gets the same messages at the same key. It returns
   * nothing if there is none, or if the runtime didn't declare `steer`. Input that no call
   * took before the turn ended runs as the thread's next turn.
   */
  steer(key: string, options?: CallOptions): Promise<Message[]>;
  /**
   * Sets what a parent's `join` receives from this turn. It is encoded as JSON and stored
   * when the turn ends well, so it must not change after the call. If it can't be encoded, the
   * turn fails.
   */
  setResult(value: unknown): void;
  /**
   * Adds a job for the app's own workers, like {@link Step.send}, that is stored when the turn
   * ends well. A turn that fails, is cancelled or is ended by botcore sends none. If data can't
   * be encoded as JSON, the turn fails.
   */
  send(queue: string, kind: string, data?: unknown): void;
}

/**
 * What {@link Turn.ask} asks. Clients get it in an event of the type "question", whose data is
 * `{ key, question }`: the key of `ask`, and an object with the same fields as this one.
 */
export interface Question {
  text: string;
  /** Optional JSON for the client, such as the choices. */
  data?: unknown;
}

/** Describes a thread to spawn. Set either `runtime` or `bot`. */
export interface Child {
  /** The child's runtime. */
  runtime?: string;
  /** The child's bot, whose newest version gives the runtime and the default refs. */
  bot?: string;
  /** The text of the child's first turn, sent as the user. */
  input: string;
  /** The only refs the child gets, besides its bot's. */
  refs?: Record<string, string>;
}

/** How a child thread's turn ended. */
export interface ChildResult {
  thread: string;
  /** What the child passed to `setResult`, if it did. */
  result?: unknown;
  /**
   * Set if the child's turn failed or was cancelled. In the second case it has the code
   * `cancelled`.
   */
  error?: Error;
}

/**
 * The stored failure of a step. It is the same on every rerun, so it has the message
 * and not the original error.
 */
export class StepError extends Error {
  override readonly name = "StepError";

  constructor(
    readonly key: string,
    /** The message of the error that fn threw. */
    readonly detail: string,
  ) {
    super(`step ${key} failed: ${detail}`);
  }
}

/**
 * Makes a {@link Runtime} out of one function, for agents that keep nothing between
 * turns. To give it a version, spread it: `{ ...custom(...), version: "2" }`.
 */
export function custom(name: string, capabilities: Capabilities, runTurn: (turn: Turn) => Promise<void> | void): Runtime {
  return { name, capabilities, open: () => ({ runTurn }) };
}
