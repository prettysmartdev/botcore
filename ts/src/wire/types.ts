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
  /** Names the notice in deletionDone. */
  id: bigint;
  thread: string;
  runtime: string;
  scope: string[];
  refs: Record<string, Ref>;
}

/** What arrives on the work stream, one at a time. */
export interface Notices {
  /** The first message arrived. */
  opened(): void;
  assign(a: Assignment): void;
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
  /** The turn that runs under the lease, if there is one. */
  running: string;
}

export type Effect = "pure" | "idempotent" | "once";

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
   * With release: a turn that was handed to the runner and that it never began to
   * run, or empty. It goes back to the queue, as if nobody had it.
   */
  unstarted: string;
}
