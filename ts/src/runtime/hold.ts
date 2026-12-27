import { Bell, BotcoreError, moment, onAbort, Lifetime, timer } from "../core/index.js";
import { crashed } from "../wire/index.js";
import type { Conn, Held, Lease, Offer } from "../wire/index.js";
import type { Log, Moment, RuntimeInfo } from "../core/index.js";

/**
 * What a hold is doing.
 *
 * - `busy`: a turn runs, or it is being accepted or ended, or the next one is being asked for.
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
  idleSince: number;
  leave(): void;
}

const leaseLost = () => new BotcoreError("lease_lost", "the lease on the thread is lost");
const cancelled = () => new BotcoreError("cancelled", "the turn was cancelled");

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
   * Lasts until the thread is lost or given up. Finished work is stored under it, so that
   * a cancel or a stopping runner doesn't throw it away.
   */
  readonly owned: Lifetime;
  /** Ends with owned, or earlier when the runner stops. Turns run under it. */
  readonly work: Lifetime;
  /**
   * Ends with work, or earlier when the runner only lets the turns finish that it has. New ones are
   * accepted and asked for under it.
   */
  readonly taking: Lifetime;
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

  #turn: { id: string; lifetime: Lifetime } | undefined;
  // A turn that is being accepted, and the same if a notice says that it was cancelled: that can
  // overtake the answer.
  #accepting = "";
  #cancelled = "";
  // The self-stop: it fires when the lease has gone unrenewed for two thirds of its
  // length, before botcore would give it to someone else. It is for the runtime's code, which may
  // do things that botcore can't refuse. So it is off while none runs and the hold only talks to
  // botcore. Then botcore says whether the lease still stands.
  #expiry: NodeJS.Timeout | undefined;
  #relied = false;
  // Its timer runs, or has run out.
  #armed = false;
  // When the call was sent that extended the lease last.
  #extended: Moment = { up: -Infinity, day: -Infinity };
  // The lease went on too long without that once during this turn, by the time of day.
  #gap = false;
  readonly #undo: (() => boolean)[];
  #setClosed!: () => void;

  /**
   * running ends when the runner takes no more turns, turns when it doesn't wait any longer for those
   * that run, and grace when it can't wait any longer for its instances.
   */
  constructor(
    running: AbortSignal,
    turns: AbortSignal,
    grace: AbortSignal,
    conn: Conn,
    o: Offer,
    runtime: RuntimeInfo,
    log: Log,
    /** How long the last text of a step may take once its turn has to stop. */
    readonly rush = 5_000,
  ) {
    this.lease = o.lease;
    this.ttl = o.ttl;
    this.runtime = runtime;
    this.calls = conn.held(o.lease, o.ttl, log);
    this.log = log;
    this.owned = new Lifetime(grace);
    this.work = new Lifetime(this.owned.signal);
    this.closed = new Promise((resolve) => (this.#setClosed = resolve));
    this.taking = new Lifetime(this.work.signal);
    this.#undo = [
      onAbort(turns, () => {
        if (turns.reason === crashed) this.loseLease();
        else this.work.end(turns.reason);
      }),
      onAbort(running, () => this.taking.end(running.reason)),
    ];
  }

  /** For how long the runner relies on the lease now. */
  get #left(): number {
    return (this.ttl * 2) / 3 - (moment().up - this.#extended.up);
  }

  #arm(): void {
    clearTimeout(this.#expiry);
    this.#armed = true;
    this.#expiry = timer(() => {
      if (this.#left > 1) return this.#arm(); // longer than a timer can be
      this.#selfStop();
    }, this.#left);
  }

  #selfStop(): void {
    if (!this.owned.ended) this.log.warn("the lease could not be renewed in time, stopping the work");
    this.loseLease();
  }

  /**
   * Whether the lease has gone unextended for longer than the runner relies on it, by either clock.
   * The one that timers go by can stand still while the machine is suspended, and then only the time
   * of day tells. That one can also be set, so nothing is stopped because of it.
   */
  get #overdue(): boolean {
    return this.#left <= 0 || moment().day - this.#extended.day >= (this.ttl * 2) / 3;
  }

  /**
   * Whether the lease may have run out since the turn was accepted. When a process that stood still
   * goes on, everything is late at once, and the timer of the self-stop can be the last to run.
   * After a machine was suspended, a heartbeat may have extended the lease again before that.
   */
  get lapsed(): boolean {
    return this.#gap || this.#overdue;
  }

  /** Stops everything that depends on the lease. */
  loseLease(): void {
    this.owned.end(leaseLost());
  }

  /**
   * Notes that a call sent at the given time extended the lease. It counts from when the call was
   * sent, as the answer may have taken a while. A call sent before the last one adds nothing.
   */
  renewed(sent: Moment): void {
    if (sent.up <= this.#extended.up) return;
    // The self-stop is due. It mustn't depend on which of the two came first.
    if (this.#armed && this.#left <= 0) return this.#selfStop();
    this.#gap ||= this.#overdue;
    this.#extended = sent;
    if (this.#relied && !this.owned.ended) this.#arm();
  }

  /**
   * Notes that botcore started a turn here, by a call sent at the given time, and turns the
   * self-stop on. The lease lasts ttl now.
   */
  accepted(sent: Moment, ttl: number): void {
    if (ttl > 0) {
      this.ttl = ttl;
      this.calls.lasts(ttl);
    } // otherwise the length it had has to do
    this.#extended = sent;
    this.#relied = true;
    this.#gap = false;
    if (!this.owned.ended) this.#arm();
  }

  /**
   * Turns the self-stop on, because the instance is about to be used again or left open. If the
   * lease was not extended for too long, it counts from the next heartbeat that works: if the
   * thread is lost, that one says so.
   */
  rely(): void {
    this.#relied = true;
    if (this.#left > 0 && !this.owned.ended) this.#arm();
  }

  /** Turns the self-stop off: from now on nothing runs, and only botcore says whether the thread is lost. */
  unrely(): void {
    this.#relied = false;
    this.#armed = false;
    clearTimeout(this.#expiry);
  }

  /** Whether the self-stop is on. */
  get relied(): boolean {
    return this.#relied;
  }

  /** Frees what the hold uses. It tells botcore nothing. */
  release(): void {
    for (const undo of this.#undo) undo();
    clearTimeout(this.#expiry);
    this.owned.end(new Error("the instance is closed"));
    this.phase = "gone";
    this.#setClosed();
  }

  /** Notes the turn that the hold tries to accept. */
  setAccepting(id: string): void {
    this.#accepting = id;
    this.#cancelled = "";
  }

  setTurn(id: string, lifetime: Lifetime): void {
    this.#turn = { id, lifetime };
    if (id === this.#cancelled) lifetime.end(cancelled());
    this.setAccepting("");
  }

  /** Cancels a turn if it is the one running, or about to. */
  cancelTurn(id: string): void {
    if (!id) return;
    if (id === this.#accepting) this.#cancelled = id;
    else if (id === this.#turn?.id) this.#turn.lifetime.end(cancelled());
  }

  /** Notes that botcore parked the turn and released the lease. */
  park(): void {
    this.phase = "gone";
    this.#turn?.lifetime.end(new BotcoreError("parked", "the turn is parked"));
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
 * has a turn waiting is left alone.
 */
export function makeRoom(holds: Iterable<Room>, max: number): void {
  let count = 0;
  let oldest: Room | undefined;
  for (const h of holds) {
    if (h.owned.ended || h.phase === "leaving" || h.phase === "gone") continue;
    count++;
    if (h.phase === "idle" && !h.waiting && (!oldest || h.idleSince < oldest.idleSince)) oldest = h;
  }
  if (count >= max) oldest?.leave();
}
