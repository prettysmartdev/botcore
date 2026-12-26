// What the lists of threads, turns and runners show, in the words of the public API.

export interface RuntimeInfo {
  name: string;
  version: string;
  replay: boolean;
  steer: boolean;
  park: boolean;
}

/** What botcore does with a step when its turn runs again. */
export type Effect =
  /** It is repeated. */
  | "pure"
  /** It is repeated with the same key. */
  | "idempotent"
  /** It is never repeated. */
  | "once";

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

/** Which tenants or runtimes to list. */
export interface NameFilter {
  /**
   * Identifiers from the metrics or the traces, at most 100. Without any, all are listed that the grant
   * covers. One that botcore doesn't know, or that the grant doesn't cover, is left out.
   */
  ids?: string[] | undefined;
}

/** A tenant that has or had a thread. */
export interface Tenant {
  /** The `tenant_id` of botcore's metrics. It is the same for as long as botcore keeps its database. */
  id: string;
  /** The first tier of the scope of its threads. */
  name: string;
}

/** A runtime that has or had a thread. */
export interface Runtime {
  /** The `runtime_id` of botcore's metrics. It is the same for as long as botcore keeps its database. */
  id: string;
  name: string;
}
