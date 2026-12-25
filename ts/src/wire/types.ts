import type { Message } from "../core/index.js";

// The schema in plain types, so that nothing above this layer sees a generated
// one. JSON is text here, as it is on the wire.

/** What a runner says when it dials in. */
export interface Hello {
  runnerId: string;
  runtimes: RuntimeInfo[];
  maxTurns: number;
}

export interface RuntimeInfo {
  name: string;
  version: string;
  replay: boolean;
  steer: boolean;
  park: boolean;
}

/** A runner's ownership of a thread. */
export interface Lease {
  thread: string;
  epoch: bigint;
  runnerId: string;
}

/**
 * A thread for the runner, under a lease, and the turn that waits there. The turn has not started and
 * counts no attempt until the runner accepts it.
 */
export interface Offer {
  lease: Lease;
  turn: string;
  /** The thread's runtime. */
  runtime: string;
  /** How long the lease lasts without a heartbeat or acceptTurn, in milliseconds. */
  ttl: number;
}

/** What became of a turn that the runner accepted. */
export interface Accepted {
  /** The turn to run. Without it, the turn is not to be run any more. */
  assignment?: Assignment;
  /** Only without an assignment: another turn of the thread waits, under the same lease. */
  offer?: Offer;
}

/** A thread for the runner, under a lease, and the turn to run. */
export interface Assignment {
  lease: Lease;
  /** How long the lease lasts without a heartbeat, in milliseconds. */
  ttl: number;
  thread: ThreadInfo;
  turn: TurnInfo;
}

export interface ThreadInfo {
  id: string;
  scope: string[];
  runtime: string;
  refs: Record<string, Ref>;
  lastSeq: number;
}

/** An opaque value a runtime saved, and the log position it was committed at. */
export interface Ref {
  value: string;
  seq: number;
}

export interface TurnInfo {
  id: string;
  input: Message[];
}

/** Says that a thread was deleted. */
export interface Deletion {
  /** Names the deletion in deletionDone. */
  id: bigint;
  /** Names this notice of it. One that comes again has another take. */
  take: string;
  thread: string;
  runtime: string;
  scope: string[];
  refs: Record<string, Ref>;
}

/** What arrives on the work stream, one at a time. */
export interface Notices {
  /** The first message arrived. */
  opened(): void;
  offer(o: Offer): void;
  cancel(thread: string, turn: string): void;
  /** A turn waits for a thread that the runner holds between turns. */
  wake(thread: string): void;
  deleted(d: Deletion): void;
}

/** What a heartbeat says about one lease. Ids are empty if there is none. */
export interface LeaseState {
  thread: string;
  lost: boolean;
  /** The lease stands but was not extended. */
  notRenewed: boolean;
  /** The running turn, if it was cancelled. */
  cancelled: string;
  /** A turn waits for a thread held between turns. */
  waiting: boolean;
}

/** What botcore does with a step when its turn runs again. */
export type Effect =
  /** It is repeated. */
  | "pure"
  /** It is repeated with the same key. */
  | "idempotent"
  /** It is never repeated. */
  | "once";

/** The start of a step: a step whose work the runner does, or one of botcore's. */
export interface Begin {
  turn: string;
  key: string;
  step:
    | { kind: "step"; effect: Effect }
    | { kind: "ask"; question: string }
    | ({ kind: "spawn" } & Spawn)
    | { kind: "join"; threads: string[] }
    | { kind: "steer" };
  /** This runner ran the step before, in this turn. */
  rerun?: boolean;
}

/** The child thread to start. Either runtime or bot is set. */
export interface Spawn {
  runtime: string;
  bot: string;
  input: Message[];
  refs: Record<string, string>;
}

/** What botcore says to do with a step. */
export type Outcome =
  | { decision: "run"; attempt: number }
  | { decision: "done"; result: Result }
  | { decision: "unknown" }
  | { decision: "parked" }
  | { decision: "wait"; retryAfter: number }
  /** An answer that this SDK doesn't know. */
  | { decision: "other" };

/** What a finished step stored: JSON, or an error message. */
export type Result = { value: string } | { error: string };

/** A finished step, stored in one transaction. */
export interface Commit {
  turn: string;
  key: string;
  result: Result;
  events: NewEvent[];
  refs: Record<string, string>;
  outbox: Job[];
}

/** A job for a queue of the app's own. data is JSON. */
export interface Job {
  queue: string;
  kind: string;
  data: string;
}

/** An event to append with a step. data is JSON. */
export interface NewEvent {
  type: string;
  id: string;
  data: string;
}

/** The end of a turn. result is JSON, if there is one. */
export interface End {
  turn: string;
  status: "done" | "failed" | "cancelled";
  result?: string;
  error?: string;
  outbox?: Job[];
}

/** Refs to store outside a step. */
export interface Save {
  refs: Record<string, string>;
  /** Also gives the thread up. */
  release: boolean;
  /**
   * With release: a turn that the runner accepted, or may have, and never began to
   * run, or empty. It goes back to the queue, as if nobody had it.
   */
  unstarted: string;
}

/** A thread to create. */
export interface NewThread {
  scope: string[];
  labels: Record<string, string>;
  /** Empty, or the runtime or the bot. The schema carries one of them. */
  runtime: string;
  bot: string;
}

/** Input for a thread. */
export interface Submit {
  thread: string;
  input: Message[];
  key: string;
  /** Sends the input to the running turn, if there is one that can take it. Otherwise it is queued. */
  steer: boolean;
}

/** What became of an answer. */
export interface Answered {
  accepted: boolean;
  /** Why it wasn't accepted, if botcore gave a reason that this version knows. */
  refusal?: "answered" | "expired" | "turn_ended";
}

/** Where the input went. */
export interface Submitted {
  turn: string;
  created: boolean;
  steered: boolean;
}

/** One version of a shared definition that threads can start from. */
export interface Bot {
  name: string;
  version: number;
  runtime: string;
  refs: Record<string, string>;
}

/** What a thread is doing. */
export type ThreadStatus =
  /** It has no unfinished turn. */
  | "idle"
  /** A turn waits for a runner, and none is running or parked. */
  | "queued"
  /** A runner has accepted a turn that has not ended. */
  | "running"
  /** A turn waits for an answer or for children, and holds no runner. */
  | "parked";

/** Which threads to list: those that fit every field that is set. */
export interface ThreadFilter {
  /**
   * A scope: the threads at it or below it. It must lie within the grant, or the call fails with
   * the code "denied". Without it, all threads that the grant covers.
   */
  under?: string[] | undefined;
  runtime?: string | undefined;
  status?: ThreadStatus | undefined;
  /** The start of the thread's id, or all of it. */
  idPrefix?: string | undefined;
}

/** A thread as a list shows it. */
export interface ThreadSummary {
  id: string;
  scope: string[];
  runtime: string;
  /** The bot that the thread started from, and its version. Empty and 0 without one. */
  bot: string;
  botVersion: number;
  /** Empty if botcore has one that this version doesn't know. */
  status: ThreadStatus | "";
  /** How many turns are queued, running or parked. */
  unfinishedTurns: number;
  /**
   * The version of the runtime that started the turn that is running or parked, or the queued one
   * that is next. Only that version can go on with it. Empty if it never started.
   */
  runtimeVersion: string;
  /** An answer to a question of the turn would be accepted. */
  questionOpen: boolean;
  /** The id of the runner that has the thread's lease, also between turns. Empty if none has. */
  runner: string;
  /** The lease of `runner` has run out, and nobody has taken the thread since. */
  leaseExpired: boolean;
  created: Date;
  /**
   * When the last event was stored or the last unfinished turn was submitted, whichever is later.
   * For a thread that had neither, it is `created`.
   */
  active: Date;
}

/** What a turn is doing, or how it ended. */
export type TurnStatus =
  /** It waits for a runner, or for the turns before it. */
  | "queued"
  /** A runner has accepted it. */
  | "running"
  /** It waits for an answer or for children, and holds no runner. */
  | "parked"
  | "done"
  | "failed"
  | "cancelled";

/** What became of a step. */
export type StepStatus =
  /**
   * It has begun, no outcome is stored, and its turn has not ended. A question that waits for an
   * answer is one, and so is a step whose runner was lost, until the turn comes to it again.
   */
  | "running"
  /** Its result is stored. */
  | "done"
  /**
   * Its error is stored: that of a "once" step, or of a question that nobody answered in time. Any
   * other step that fails can be run again, so it stays without an outcome.
   */
  | "failed"
  /**
   * Nobody knows whether its work was done: a "once" step that was lost with its runner, or had no
   * stored outcome when its turn ended.
   */
  | "unknown"
  /** Any other step that had no stored outcome when its turn ended. */
  | "unfinished";

/** A turn as a list shows it. It has no input, result or error: these are in the events. */
export interface TurnSummary {
  id: string;
  /** Empty if botcore has one that this version doesn't know. */
  status: TurnStatus | "";
  /** How often a runner started it since it last parked. */
  attempts: number;
  /** The version of the runtime that started it. Empty if none has. */
  runtimeVersion: string;
  /** An answer to a question of the turn would be accepted. */
  questionOpen: boolean;
  created: Date;
  /** When it first started, if it did. */
  started: Date | undefined;
  /** When it ended, if it did. */
  ended: Date | undefined;
  /**
   * In the order in which botcore's database sorts their keys, and not in that in which they began.
   * It is the same for every page, but Postgres and SQLite can sort the same keys differently.
   */
  steps: StepSummary[];
  /**
   * Empty if `steps` has all. Otherwise it is the `page` with which `listTurns` gives this turn
   * alone, with the steps after these.
   */
  moreSteps: string;
}

/** A step as a list shows it, without its result or error. */
export interface StepSummary {
  key: string;
  /** Empty for a step whose work botcore does, such as a question or a wait for children. */
  effect: Effect | "";
  /** Empty if botcore has one that this version doesn't know. */
  status: StepStatus | "";
  /** How often it began. */
  attempts: number;
  /** When it first began. */
  began: Date;
}

/** A runner that is connected to botcore. */
export interface ConnectedRunner {
  /** The runner's own. It is unique only among the runners of one token. */
  id: string;
  /** The id of the token that it connected with. Empty for one without a stored token, such as BOTCORE_TOKEN. */
  token: string;
  runtimes: RuntimeInfo[];
  /** The tenants whose threads it may have. Empty means all. */
  tenants: string[];
  /** How many threads it holds at once at most. */
  maxThreads: number;
  /** How many it holds now, idle ones included. */
  heldThreads: number;
  /** When the connection began. */
  connected: Date;
  /** When its instance last wrote it down. */
  seen: Date;
  /** The botcore instance that it is connected to. An instance has a new id after each start. */
  instance: string;
  /** The protocol version that it speaks. */
  protocol: string;
}

/**
 * Which threads a subscription covers. It is a rule and not a list: a thread that is created
 * later is covered at once.
 *
 * - `thread`: one thread.
 * - `tree`: the root of a tree and every thread below it.
 * - `under`: every thread at or below a path of tiers. The first is the tenant, and there must be one.
 * - `anyOf`: every thread that one of the selectors covers, as one stream.
 */
export type Selector = { thread: string } | { tree: string } | { under: string[] } | { anyOf: Selector[] };

/** What to follow, and from where: after the cursor, or without one from the first event or from now on. */
export interface Subscribe {
  selector: Selector;
  cursor: string;
  beginning: boolean;
}
