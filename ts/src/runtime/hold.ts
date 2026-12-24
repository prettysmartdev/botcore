import { BotcoreError } from "../core/index.js";
import { Bell, crashed, now, onAbort, Scope, timer } from "../wire/index.js";
import type { Assignment, Conn, Held, Lease, RuntimeInfo } from "../wire/index.js";
import type { Log } from "../core/index.js";

/**
 * What a hold is doing.
 *
 * - `busy`: a turn runs, or the next one is being asked for.
 * - `idle`: the instance is open and waits for a turn.
 * - `leaving`: the thread is being given up. Its lease is still renewed while the
 *   instance is paused.
 * - `gone`: the lease was handed back, so there is nothing left to renew.
 */
export type Phase = "busy" | "idle" | "leaving" | "gone";

/** What makeRoom looks at. */
export interface Room {
  owned: { readonly ended: boolean };
  phase: Phase;
  waiting: boolean;
  unsure: boolean;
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
  readonly ttl: number;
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
  /**
   * Set when a call that can start a turn failed, so that one may have started without
   * this hold knowing.
   */
  unsure = false;
  /** Rings when an idle hold has something to look at. */
  readonly news = new Bell();

  #turn: { id: string; scope: Scope } | undefined;
  // The turns this hold ran or runs.
  readonly #taken = new Set<string>();
  // A turn that a heartbeat named as running here and that was not taken then: the
  // answer that carried it never arrived.
  #stray = "";
  // The self-stop: it fires when the lease has gone unrenewed for two thirds of its
  // length, before botcore would give it to someone else.
  #expiry: NodeJS.Timeout | undefined;
  readonly #undo: () => boolean;
  #setClosed!: () => void;

  /** running ends when the runner stops, and grace when it can't wait any longer for its instances. */
  constructor(running: AbortSignal, grace: AbortSignal, conn: Conn, a: Assignment, runtime: RuntimeInfo, log: Log) {
    this.lease = a.lease;
    this.ttl = a.ttl;
    this.runtime = runtime;
    this.calls = conn.held(a.lease, a.ttl);
    this.log = log;
    this.owned = new Scope(grace);
    this.work = new Scope(this.owned.signal);
    this.closed = new Promise((resolve) => (this.#setClosed = resolve));
    this.#expireIn(this.#trust);
    this.#undo = onAbort(running, () => {
      if (running.reason === crashed) this.loseLease();
      else this.work.end(running.reason);
    });
  }

  /** How long after a renewal the runner relies on the lease. */
  get #trust(): number {
    return (this.ttl * 2) / 3;
  }

  #expireIn(ms: number): void {
    clearTimeout(this.#expiry);
    const at = now() + ms;
    this.#expiry = timer(() => {
      if (at - now() > 1) return this.#expireIn(at - now()); // longer than a timer can be
      if (!this.owned.ended) this.log.warn("the lease could not be renewed in time, stopping the work");
      this.loseLease();
    }, ms);
  }

  /** Stops everything that depends on the lease. */
  loseLease(): void {
    this.owned.end(leaseLost());
  }

  /**
   * Notes that a heartbeat sent at the given time worked. The lease counts from when it
   * was sent, as the answer may have taken a while.
   */
  renewed(sent: number): void {
    if (!this.owned.ended) this.#expireIn(this.#trust - (now() - sent));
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
    this.#taken.add(id);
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
   * Notes the turn that botcore says is running under the lease. If the hold never got
   * it, it has to ask for it.
   */
  runs(id: string): void {
    if (!id || this.#taken.has(id)) return;
    this.#stray = id;
    this.woke();
  }

  /** The turn that started here without the hold getting it, if it knows of one, or empty. */
  get missed(): string {
    return this.#taken.has(this.#stray) ? "" : this.#stray;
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
 * has a turn waiting, or that may have, is left alone.
 */
export function makeRoom(holds: Iterable<Room>, max: number): void {
  let count = 0;
  let oldest: Room | undefined;
  for (const h of holds) {
    if (h.owned.ended || (h.phase !== "busy" && h.phase !== "idle")) continue;
    count++;
    if (h.phase === "idle" && !h.waiting && !h.unsure && (!oldest || h.idleSince < oldest.idleSince)) oldest = h;
  }
  if (count >= max) oldest?.leave();
}
