// A scripted stand-in for botcore, for the SDK's own tests. It speaks the real protocol,
// and is scripted in the wire layer's plain types so that the tests above it need no
// generated code.

import type { IncomingHttpHeaders } from "node:http";

import type { Event } from "../core/index.js";
import type * as t from "../wire/index.js";
import { Queue } from "./queue.js";
import { serve } from "./serve.js";
import type { Backend, Next, Notice, Served, Text } from "./serve.js";

export { Queue } from "./queue.js";
export { plain, serve, unreachable } from "./serve.js";
export type { Backend, Next, Notice, Served, Text } from "./serve.js";

type Awaitable<T> = T | Promise<T>;

/** Replaces the default behaviour, one call each. */
export interface Hooks {
  /** By default a step runs, and once committed returns what was stored. */
  begin?(b: t.Begin): Awaitable<t.Outcome>;
  /** By default a step is stored. */
  commit?(c: t.Commit): Awaitable<void>;
  /** By default there is no next turn. */
  end?(e: t.End): Awaitable<t.Assignment | undefined>;
  /** By default every lease is renewed. */
  heartbeat?(leases: t.Lease[]): Awaitable<t.LeaseState[]>;
  /** By default there is no turn. */
  next?(n: Next): Awaitable<t.Assignment | undefined>;
  /** By default they are only recorded. */
  saveRefs?(l: t.Lease, s: t.Save): Awaitable<void>;
}

/** The method names of the runtime service and of listEvents, as in failNext. */
export type Method = keyof Backend;

/** The stand-in. What it was sent is in its fields, in order. */
export class Server implements Backend {
  readonly headers: IncomingHttpHeaders[] = [];
  readonly hellos: t.Hello[] = [];
  readonly leases: t.Lease[] = [];
  readonly begins: t.Begin[] = [];
  readonly commits: t.Commit[] = [];
  readonly ends: t.End[] = [];
  readonly texts: Text[] = [];
  readonly nexts: Next[] = [];
  readonly saves: t.Save[] = [];
  /** The ids given to deletionDone. */
  readonly confirmed: bigint[] = [];
  /** How many work streams have ended. */
  left = 0;
  /** The log that listEvents reads. */
  events: Event[] = [];

  readonly #hooks: Hooks;
  readonly #notices = new Queue<Notice | "drop">();
  readonly #stored = new Map<string, t.Result>();
  readonly #fail = new Map<Method, Error[]>();
  readonly #calls = new Map<Method, number>();
  #served!: Served;

  private constructor(hooks: Hooks) {
    this.#hooks = hooks;
  }

  /** Starts a stand-in. It has to be closed. */
  static async start(hooks: Hooks = {}): Promise<Server> {
    const s = new Server(hooks);
    s.#served = await serve(s, (h) => s.headers.push(h));
    return s;
  }

  get url(): string {
    return this.#served.url;
  }

  close(): Promise<void> {
    return this.#served.close();
  }

  /** Makes the next calls of a method fail with errs. */
  failNext(method: Method, ...errs: Error[]): void {
    this.#fail.set(method, [...(this.#fail.get(method) ?? []), ...errs]);
  }

  /** Sends a notice on the work stream. */
  send(n: Notice): void {
    this.#notices.push(n);
  }

  assign(a: t.Assignment): void {
    this.send({ assign: a });
  }

  cancel(thread: string, turn: string): void {
    this.send({ cancel: { thread, turn } });
  }

  /** Ends the work stream that is open now. */
  dropStream(): void {
    this.#notices.push("drop");
  }

  /** How often a method was called, failed calls included. */
  calls(method: Method): number {
    return this.#calls.get(method) ?? 0;
  }

  #enter(method: Method): void {
    this.#calls.set(method, this.calls(method) + 1);
    const err = this.#fail.get(method)?.shift();
    if (err) throw err;
  }

  async *work(signal: AbortSignal, hello: t.Hello): AsyncIterable<Notice> {
    this.#enter("work");
    this.hellos.push(hello);
    yield {};
    try {
      for (;;) {
        const n = await this.#notices.next(signal);
        if (!n || n === "drop") return;
        yield n;
      }
    } finally {
      this.left++;
    }
  }

  async beginStep(lease: t.Lease, b: t.Begin): Promise<t.Outcome> {
    this.#enter("beginStep");
    this.begins.push(b);
    this.leases.push(lease);
    if (this.#hooks.begin) return this.#hooks.begin(b);
    const result = this.#stored.get(`${b.turn}/${b.key}`);
    return result ? { decision: "done", result } : { decision: "run", attempt: 1 };
  }

  async commitStep(_lease: t.Lease, c: t.Commit): Promise<void> {
    this.#enter("commitStep");
    await this.#hooks.commit?.(c);
    this.commits.push(c);
    this.#stored.set(`${c.turn}/${c.key}`, c.result);
  }

  async streamText(_lease: t.Lease, _turn: string, text: Text): Promise<void> {
    this.#enter("streamText");
    this.texts.push(text);
  }

  async endTurn(_lease: t.Lease, e: t.End): Promise<t.Assignment | undefined> {
    this.#enter("endTurn");
    this.ends.push(e);
    return this.#hooks.end?.(e);
  }

  async nextTurn(_lease: t.Lease, n: Next): Promise<t.Assignment | undefined> {
    this.#enter("nextTurn");
    this.nexts.push(n);
    return this.#hooks.next?.(n);
  }

  async saveRefs(lease: t.Lease, s: t.Save): Promise<void> {
    this.#enter("saveRefs");
    this.saves.push(s);
    await this.#hooks.saveRefs?.(lease, s);
  }

  async heartbeat(leases: t.Lease[]): Promise<t.LeaseState[]> {
    this.#enter("heartbeat");
    if (this.#hooks.heartbeat) return this.#hooks.heartbeat(leases);
    return leases.map((l) => state(l.thread));
  }

  async deletionDone(_runner: string, id: bigint): Promise<void> {
    this.#enter("deletionDone");
    this.confirmed.push(id);
  }

  /** Gives two events at a time unless asked for fewer. */
  async listEvents(_thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }> {
    this.#enter("listEvents");
    const events = this.events.filter((e) => e.seq > after).slice(0, limit === 1 ? 1 : 2);
    return { events, lastSeq: this.events.at(-1)?.seq ?? 0 };
  }
}

/** The state of a lease that was renewed, changed as given. */
export function state(thread: string, change: Partial<t.LeaseState> = {}): t.LeaseState {
  return { thread, lost: false, notRenewed: false, cancelled: "", waiting: false, running: "", ...change };
}

/** Waits until ok returns true, and throws if that takes too long. */
export async function until(what: string, ok: () => boolean): Promise<void> {
  const deadline = performance.now() + 20_000;
  while (!ok()) {
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}
