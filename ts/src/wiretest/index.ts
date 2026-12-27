// A scripted stand-in for botcore, for the SDK's own tests. It speaks the real protocol,
// and is scripted in the wire layer's plain types so that the tests above it need no
// generated code.

import type { IncomingHttpHeaders } from "node:http";

import { BotcoreError } from "../core/index.js";
import type * as core from "../core/index.js";
import type { Event, Update } from "../core/index.js";
import type * as t from "../wire/index.js";
import { Queue } from "./queue.js";
import { serve } from "./serve.js";
import type { Accept, Answer, Backend, ClientBackend, Notice, Served, Text } from "./serve.js";

export { Queue } from "./queue.js";
export { badText, hostile, badProviders, instrumentHTTP } from "./telemetry.js";
export { plain, serve, unreachable } from "./serve.js";
export type { Accept, Answer, Backend, ClientBackend, Notice, Served, Text } from "./serve.js";

type Awaitable<T> = T | Promise<T>;

/** The id of the nth thread that somebody creates, in the form that botcore's have. */
export const threadId = (n: number): string => `0000007d-0000-4000-8000-${String(n).padStart(12, "0")}`;

/** The id of the turn of the nth submit. */
export const turnId = (n: number): string => `00000070-0000-4000-8000-${String(n).padStart(12, "0")}`;

/** Replaces the default behaviour, one call each. */
export interface Hooks {
  /** By default a step runs, and once committed returns what was stored. */
  begin?(b: t.Begin): Awaitable<t.Outcome>;
  /** By default a step is stored. */
  commit?(c: t.Commit): Awaitable<void>;
  /** By default text is stored. Early text isn't for this hook. */
  text?(text: Text): Awaitable<void>;
  /** By default a turn that was assigned is handed out, each time it is asked for, and any other is not to be run. */
  accept?(a: Accept): Awaitable<t.Accepted>;
  /** By default there is no next turn. An assignment is offered as by assign. */
  end?(e: t.End): Awaitable<t.Assignment | undefined>;
  /** By default every lease is renewed. */
  heartbeat?(leases: t.Lease[]): Awaitable<t.LeaseState[]>;
  /** By default there is no turn. An assignment is offered as by assign. */
  next?(runtime: core.RuntimeInfo): Awaitable<t.Assignment | undefined>;
  /** By default they are only recorded. */
  saveRefs?(l: t.Lease, s: t.Save): Awaitable<void>;
  /** By default the stream has one checkpoint and stays open. When it returns, the connection breaks. */
  subscribe?(signal: AbortSignal, s: t.Subscribe): AsyncIterable<Update>;
}

/** The method names of both services, as in failNext. */
export type Method = keyof (Backend & ClientBackend);

/** The stand-in. What it was sent is in its fields, in order. */
export class Server implements Backend, ClientBackend {
  readonly headers: IncomingHttpHeaders[] = [];
  readonly hellos: t.Hello[] = [];
  readonly leases: t.Lease[] = [];
  /** The leases that listEvents was called with. */
  readonly reads: (t.Lease | undefined)[] = [];
  readonly begins: t.Begin[] = [];
  readonly commits: t.Commit[] = [];
  readonly ends: t.End[] = [];
  readonly texts: Text[] = [];
  /** The text that was only for live readers. */
  readonly early: Text[] = [];
  readonly accepts: Accept[] = [];
  /** The runtimes that nextTurn was called for. */
  readonly nexts: core.RuntimeInfo[] = [];
  readonly saves: t.Save[] = [];
  /** The ids and takes given to deletionDone, such as "7/a". */
  readonly confirmed: string[] = [];
  /** What an app sent, by method. */
  readonly threads: t.NewThread[] = [];
  readonly submits: t.Submit[] = [];
  readonly answers: Answer[] = [];
  readonly cancels: [target: string, id: string][] = [];
  readonly deletes: { thread: string; tree: boolean }[] = [];
  readonly bots: t.Bot[] = [];
  readonly subscribes: t.Subscribe[] = [];
  /** What listThreads was called with. */
  readonly lists: { filter: core.ThreadFilter; limit: number; page: string }[] = [];
  /** What the lists have. Nothing filters them. */
  listed: { threads: core.ThreadSummary[]; runners: core.ConnectedRunner[] } = { threads: [], runners: [] };
  /** What listTurns was called with. */
  readonly turnLists: { thread: string; limit: number; page: string }[] = [];
  /** What listTurns has. A page that is a key of `more` gives those turns. */
  turns: { all: core.TurnSummary[]; more: Record<string, core.TurnSummary[]> } = { all: [], more: {} };
  /** What listTenants and listRuntimes were called with. */
  readonly nameLists: { call: string; ids: string[]; limit: number; page: string }[] = [];
  /** What listTenants and listRuntimes have. */
  names: { tenants: core.Tenant[]; runtimes: core.Runtime[] } = { tenants: [], runtimes: [] };
  /** How many work streams have ended. */
  left = 0;
  /** The log that listEvents reads. */
  events: Event[] = [];

  readonly #hooks: Hooks;
  readonly #notices = new Queue<Notice | "drop">();
  /** The assignments that were offered, by lease and turn. */
  readonly #assigned = new Map<string, t.Assignment>();
  readonly #stored = new Map<string, t.Result>();
  readonly #fail = new Map<Method, Error[]>();
  readonly #calls = new Map<Method, number>();
  readonly #parents: [method: string, traceparent: string][] = [];
  #served!: Served;

  private constructor(hooks: Hooks) {
    this.#hooks = hooks;
  }

  /** Starts a stand-in. It has to be closed. */
  static async start(hooks: Hooks = {}): Promise<Server> {
    const s = new Server(hooks);
    s.#served = await serve(s, (h, path) => {
      s.headers.push(h);
      s.#parents.push([path.split("/").at(-1)!, String(h.traceparent ?? "")]);
    });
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

  /** Offers a turn, and answers the runner that accepts it with the assignment. */
  assign(a: t.Assignment): void {
    this.send({ offer: this.#offer(a) });
  }

  #offer(a: t.Assignment): t.Offer {
    this.#assigned.set(named(a.lease, a.turn.id), a);
    return { lease: a.lease, turn: a.turn.id, runtime: a.thread.runtime, ttl: a.ttl };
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

  /** The traceparent of each call of a method, named as in the schema, and empty for one without. */
  parents(method: string): string[] {
    return this.#parents.filter(([name]) => name === method).map(([, parent]) => parent);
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
    if (text.early) return void this.early.push(text);
    this.#enter("streamText");
    await this.#hooks.text?.(text);
    this.texts.push(text);
  }

  async acceptTurn(lease: t.Lease, a: Accept): Promise<t.Accepted> {
    this.#enter("acceptTurn");
    this.accepts.push(a);
    if (this.#hooks.accept) return this.#hooks.accept(a);
    const assignment = this.#assigned.get(named(lease, a.turn));
    return assignment ? { assignment } : {};
  }

  async endTurn(_lease: t.Lease, e: t.End): Promise<t.Offer | undefined> {
    this.#enter("endTurn");
    this.ends.push(e);
    const next = await this.#hooks.end?.(e);
    return next && this.#offer(next);
  }

  async nextTurn(_lease: t.Lease, runtime: core.RuntimeInfo): Promise<t.Offer | undefined> {
    this.#enter("nextTurn");
    this.nexts.push(runtime);
    const next = await this.#hooks.next?.(runtime);
    return next && this.#offer(next);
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

  async deletionDone(_runner: string, id: bigint, take: string): Promise<void> {
    this.#enter("deletionDone");
    this.confirmed.push(`${id}/${take}`);
  }

  /** Gives two events at a time unless asked for fewer. */
  async listEvents(lease: t.Lease | undefined, _thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }> {
    this.#enter("listEvents");
    this.reads.push(lease);
    const events = this.events.filter((e) => e.seq > after).slice(0, limit === 1 ? 1 : 2);
    return { events, lastSeq: this.events.at(-1)?.seq ?? 0 };
  }

  async createThread(n: t.NewThread): Promise<string> {
    this.#enter("createThread");
    this.threads.push(n);
    return threadId(this.threads.length);
  }

  async submit(s: t.Submit): Promise<t.Submitted> {
    this.#enter("submit");
    this.submits.push(s);
    return { turn: turnId(this.submits.length), created: true, steered: s.steer };
  }

  async answer(a: Answer): Promise<t.Answered> {
    this.#enter("answer");
    this.answers.push(a);
    return this.answers.length === 1 ? { accepted: true } : { accepted: false, refusal: "answered" };
  }

  async cancelWork(target: string, id: string): Promise<void> {
    this.#enter("cancelWork");
    this.cancels.push([target, id]);
  }

  async delete(thread: string, tree: boolean): Promise<void> {
    this.#enter("delete");
    this.deletes.push({ thread, tree });
  }

  async putBot(b: Omit<t.Bot, "version">): Promise<{ bot: t.Bot; created: boolean }> {
    this.#enter("putBot");
    const bot = { ...b, version: this.bots.length + 1 };
    this.bots.push(bot);
    return { bot, created: true };
  }

  async getBot(name: string, version: number): Promise<t.Bot> {
    this.#enter("getBot");
    const bot = this.bots.findLast((b) => b.name === name && (!version || b.version === version));
    if (!bot) throw new BotcoreError("not_found", `there is no bot ${name}`);
    return bot;
  }

  /** Gives two at a time unless asked for fewer. */
  async listThreads(filter: core.ThreadFilter, limit: number, page: string): Promise<{ threads: core.ThreadSummary[]; next: string }> {
    this.#enter("listThreads");
    this.lists.push({ filter, limit, page });
    const { some, next } = pageOf(this.listed.threads, limit, page);
    return { threads: some, next };
  }

  async listRunners(limit: number, page: string): Promise<{ runners: core.ConnectedRunner[]; next: string }> {
    this.#enter("listRunners");
    const { some, next } = pageOf(this.listed.runners, limit, page);
    return { runners: some, next };
  }

  async listTurns(thread: string, limit: number, page: string): Promise<{ turns: core.TurnSummary[]; next: string }> {
    this.#enter("listTurns");
    this.turnLists.push({ thread, limit, page });
    const more = this.turns.more[page];
    if (more) return { turns: more, next: "" };
    const { some, next } = pageOf(this.turns.all, limit, page);
    return { turns: some, next };
  }

  async listTenants(ids: string[], limit: number, page: string): Promise<{ tenants: core.Tenant[]; next: string }> {
    const { some, next } = this.#listNames("listTenants", this.names.tenants, ids, limit, page);
    return { tenants: some, next };
  }

  async listRuntimes(ids: string[], limit: number, page: string): Promise<{ runtimes: core.Runtime[]; next: string }> {
    const { some, next } = this.#listNames("listRuntimes", this.names.runtimes, ids, limit, page);
    return { runtimes: some, next };
  }

  #listNames<T extends { id: string }>(call: "listTenants" | "listRuntimes", all: T[], ids: string[], limit: number, page: string) {
    this.#enter(call);
    this.nameLists.push({ call, ids, limit, page });
    return pageOf(ids.length ? all.filter(({ id }) => ids.includes(id)) : all, limit, page);
  }

  async *subscribe(signal: AbortSignal, s: t.Subscribe): AsyncIterable<Update> {
    this.#enter("subscribe");
    this.subscribes.push(s);
    if (this.#hooks.subscribe) return yield* this.#hooks.subscribe(signal, s);
    yield { type: "checkpoint", cursor: s.cursor || "1.1", live: true };
    await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
  }
}

function pageOf<T>(all: T[], limit: number, page: string): { some: T[]; next: string } {
  const from = Number(page);
  const to = from + (limit === 1 ? 1 : 2);
  return { some: all.slice(from, to), next: to < all.length ? String(to) : "" };
}

const named = (l: t.Lease, turn: string) => `${l.thread}/${l.epoch}/${turn}`;

/** The state of a lease that was renewed, changed as given. */
export function state(thread: string, change: Partial<t.LeaseState> = {}): t.LeaseState {
  return { thread, lost: false, notRenewed: false, cancelled: "", waiting: false, ...change };
}

/** Waits until ok returns true, and throws if that takes too long. */
export async function until(what: string, ok: () => boolean): Promise<void> {
  const deadline = performance.now() + 60_000;
  while (!ok()) {
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}
