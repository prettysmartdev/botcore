import { BotcoreError } from "../core/index.js";
import { Bell, crashed, now, onAbort, Scope, timer } from "../wire/index.js";
import type { Conn, Held, Lease, Offer, RuntimeInfo } from "../wire/index.js";
import type { Log } from "../core/index.js";

/**
 * What a hold is doing.
 *
 * - `busy`: a turn runs, or the next one is being asked for or accepted.
 * - `ending`: a turn has run, and botcore hasn't confirmed its end. Nothing runs any more, so
 *   there is no self-stop.
 * - `idle`: the instance is open and waits for a turn.
 * - `leaving`: the thread is being given up. Its lease is still renewed while the
 *   instance is paused.
 * - `gone`: the lease was handed back, so there is nothing left to renew.
 */
export type Phase = "busy" | "ending" | "idle" | "leaving" | "gone";

/** What makeRoom looks at. */
export interface Room {
  owned: { readonly ended: boolean };
  phase: Phase;
  waiting: boolean;
  idleSince: number;
  leave(): void;
}

const leaseLost = () => new BotcoreError("lease_lost", "the lease on the thread is lost");

/**
 * A thread this runner owns. One task, Runner.#serve, does everything with it, one
 * thing after the other. The rest of the runner only signals it.
 */
export class Hold implements Room {
  readonly lease: Lease;
  /** How long the lease lasts without being renewed. An offer's is shorter than a turn's. */
  ttl: number;
  readonly runtime: RuntimeInfo;
  readonly calls: Held;
  readonly log: Log;

  /**
   * Lasts as long as the lease can be trusted. Finished work is stored under it, so that
   * a cancel or a stopping runner doesn't throw it away.
   */
  readonly owned: Scope;
  /** Ends with owned, or earlier when the runner stops. Turns run under it. */
  readonly work: Scope;
  /** Settles when the instance is closed. */
  readonly closed: Promise<void>;
  /** The same of the hold this runner had on the thread earlier, if any. */
  before: Promise<void> | undefined;

  phase: Phase = "busy";
  /** A wake arrived and hasn't been looked at. */
  waiting = false;
  idleSince = 0;
  /** Rings when an idle hold has something to look at. */
  readonly news = new Bell();

  #turn: { id: string; scope: Scope } | undefined;
  // The self-stop: it fires when the lease has gone unrenewed for two thirds of its
  // length, before botcore would give it to someone else.
  #expiry: NodeJS.Timeout | undefined;
  // When it fires.
  #expires = 0;
  readonly #undo: () => boolean;
  #setClosed!: () => void;

  /** running ends when the runner stops, and grace when it can't wait any longer for its instances. */
  constructor(running: AbortSignal, grace: AbortSignal, conn: Conn, o: Offer, runtime: RuntimeInfo, log: Log) {
    this.lease = o.lease;
    this.ttl = o.ttl;
    this.runtime = runtime;
    this.calls = conn.held(o.lease, o.ttl);
    this.log = log;
    this.owned = new Scope(grace);
    this.work = new Scope(this.owned.signal);
    this.closed = new Promise((resolve) => (this.#setClosed = resolve));
    this.#expireAt(now() + this.#trust);
    this.#undo = onAbort(running, () => {
      if (running.reason === crashed) this.loseLease();
      else this.work.end(running.reason);
    });
  }

  /** How long after a renewal the runner relies on the lease. */
  get #trust(): number {
    return (this.ttl * 2) / 3;
  }

  #expireAt(at: number): void {
    clearTimeout(this.#expiry);
    this.#expires = at;
    this.#expiry = timer(() => {
      if (at - now() > 1) return this.#expireAt(at); // longer than a timer can be
      if (!this.owned.ended) this.log.warn("the lease could not be renewed in time, stopping the work");
      this.loseLease();
    }, at - now());
  }

  /** Stops everything that depends on the lease. */
  loseLease(): void {
    this.owned.end(leaseLost());
  }

  /**
   * Notes that a call sent at the given time extended the lease. It counts from when the call was
   * sent, as the answer may have taken a while. A call sent before the last one adds nothing.
   */
  renewed(sent: number): void {
    if (this.owned.ended || this.phase === "ending") return;
    this.#expireAt(Math.max(this.#expires, sent + this.#trust));
  }

  /** Notes that botcore started a turn here, by a call sent at the given time. The lease lasts ttl now. */
  accepted(sent: number, ttl: number): void {
    if (ttl <= 0) return; // the length of the offer has to do
    this.ttl = ttl;
    this.calls.lasts(ttl);
    this.renewed(sent);
  }

  /**
   * Notes that a turn has run and that only its end is left to store. The lease protects no work
   * any more, and botcore takes the end until it has given the thread to someone else, however long
   * ago the last renewal was.
   */
  ending(): void {
    this.phase = "ending";
    clearTimeout(this.#expiry);
    this.#expires = 0;
  }

  /** Notes that botcore has the end of the turn. The self-stop begins again with the next renewal. */
  ended(): void {
    if (this.phase === "ending") this.phase = "busy";
  }

  /** Frees what the hold uses. It tells botcore nothing. */
  release(): void {
    this.#undo();
    clearTimeout(this.#expiry);
    this.owned.end(new Error("the instance is closed"));
    this.phase = "gone";
    this.#setClosed();
  }

  setTurn(id: string, scope: Scope): void {
    this.#turn = { id, scope };
  }

  /** Cancels a turn if it is the one running. */
  cancelTurn(id: string): void {
    if (id && this.#turn?.id === id) this.#turn.scope.end(new BotcoreError("cancelled", "the turn was cancelled"));
  }

  /** Notes that botcore parked the turn and released the lease. */
  park(): void {
    this.phase = "gone";
    this.#turn?.scope.end(new BotcoreError("parked", "the turn is parked"));
  }

  /** Notes that the lease is not to be renewed any more. */
  handedBack(): void {
    this.phase = "gone";
  }

  /** Marks the hold as idle since the given time. */
  rest(since: number): void {
    this.phase = "idle";
    this.idleSince = since;
  }

  /** Tells an idle hold to give the thread up. */
  leave(): void {
    this.phase = "leaving";
    this.news.ring();
  }

  /**
   * Notes that a turn may be waiting. It can come at any time, also just before the hold
   * becomes idle.
   */
  woke(): void {
    this.waiting = true;
    this.news.ring();
  }

  /**
   * Makes an idle hold busy, to ask for its next turn. It reports false if the hold was
   * told to leave first.
   */
  resume(): boolean {
    if (this.phase !== "idle") return false;
    this.phase = "busy";
    this.waiting = false;
    return true;
  }

  /**
   * Begins to give the thread up. It reports false if there is nothing to give up,
   * because the lease is gone already.
   */
  depart(): boolean {
    if (!this.renewable) return false;
    this.phase = "leaving";
    return true;
  }

  /** Whether the lease should be in the next heartbeat. */
  get renewable(): boolean {
    return this.phase !== "gone" && !this.owned.ended;
  }
}

/**
 * Gives the thread back that has been idle the longest, if the runner holds as many as
 * it may. So a full runner always has a slot for a thread that needs one. Threads that
 * are on their way out don't count: their slots are about to be free. An idle thread that
 * has a turn waiting is left alone. It reports false if the runner still holds more than it may,
 * because it has no thread to give back.
 */
export function makeRoom(holds: Iterable<Room>, max: number): boolean {
  let count = 0;
  let oldest: Room | undefined;
  for (const h of holds) {
    if (h.owned.ended || h.phase === "leaving" || h.phase === "gone") continue;
    count++;
    if (h.phase === "idle" && !h.waiting && (!oldest || h.idleSince < oldest.idleSince)) oldest = h;
  }
  if (count >= max && oldest) {
    oldest.leave();
    count--;
  }
  return count <= max;
}
