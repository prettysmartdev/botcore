import { BotcoreError, decodeExactJSON, decodeJSON, duration, encodeJSON } from "../core/index.js";
import type { ErrorCode, Event, Message } from "../core/index.js";
import type * as core from "../core/index.js";
import type { Child, Effect, Question } from "../runtime/index.js";
import type * as t from "../wire/index.js";
import { Queue, state } from "../wiretest/index.js";
import type { Accept, Backend, Notice, Text } from "../wiretest/index.js";

export const threadId = "thread-1";
// Long enough for a slow machine, and shorter than patience, so that a runner that lets go
// without a word doesn't fail the test.
const leaseTTL = 5_000;
const maxAttempts = 5;
/** How often a runner that stops can hand a turn back uncounted. */
const maxHandbacks = 10;
const maxRefBytes = 4 << 10;
const eventsPage = 100;

/** How a turn, or a child, ended. */
export interface End {
  status: "done" | "failed" | "cancelled";
  /** What the turn passed to `setResult`, as JSON keeps it. */
  result?: unknown;
  error?: string;
}

/** An entry in a turn's journal. */
export interface StepRecord {
  key: string;
  kind: "step" | "ask" | "spawn" | "join" | "steer";
  /** Set if `kind` is "step". */
  effect?: Effect;
  state: "begun" | "done" | "failed" | "unknown";
  /** How often the step began, once per owner of the thread. */
  attempts: number;
  result?: unknown;
  error?: string;
}

/** A thread that a turn spawned. */
export interface ChildRecord extends Child {
  id: string;
  turn: string;
  key: string;
}

/** A job that a step or a turn sent. */
export interface JobRecord {
  turn: string;
  /** The key of the step that sent it, or empty if the turn did. */
  step: string;
  queue: string;
  kind: string;
  data: unknown;
}

export interface Settings {
  scope: string[];
  refs: Record<string, string>;
  askLimit: number;
  spawns?: string[];
}

interface Runner {
  id: string;
  notices: Queue<Notice>;
  /** Set once it has dialled in. */
  runtime?: core.RuntimeInfo;
  /** It gets no more work. */
  retired: boolean;
  /** Its calls are refused. */
  killed: boolean;
}

interface TurnState {
  id: string;
  input: Message[];
  status: End["status"] | "queued" | "running" | "parked";
  /** The epoch it started under last. */
  epoch: bigint;
  /** The runtime that started the turn last. */
  runtime: core.RuntimeInfo;
  attempts: number;
  handbacks: number;
  cancelled: boolean;
  /** What a parked turn waits for has arrived. */
  woken: boolean;
  steps: StepState[];
  /** Not yet taken. */
  steer: Message[][];
  end?: End;
}

interface StepState extends StepRecord {
  epoch: bigint;
  /** The result as it was stored. */
  json?: string;
  question?: Question;
  asked: number;
  /** JSON. */
  answer?: string;
  join: string[];
  /** How many bytes of text are stored. */
  text: number;
}

type ChildState = ChildRecord & { end?: End };

const fail = (code: ErrorCode, detail: string, fix?: string) => new BotcoreError(code, detail, fix);
const invalid = (detail: string) => fail("invalid", detail);

/** The stand-in: one thread with its turns, journal, log and refs. */
export class Botcore implements Backend {
  readonly events: Event[] = [];
  readonly children: ChildState[] = [];
  readonly jobs: JobRecord[] = [];
  /** Without a prototype, because the runtime names them, and "__proto__" is a name too. */
  readonly refs = Object.create(null) as Record<string, t.Ref>;
  /** The runner that holds the thread, or empty. */
  owner = "";
  /** The deletion was confirmed. */
  cleaned = false;

  readonly #settings: Settings;
  readonly #runtime: string;
  readonly #runners = new Map<string, Runner>();
  readonly #turns: TurnState[] = [];
  #epoch = 0n;
  /** The owner holds the thread between turns. */
  #idle = false;
  /** The turn that the owner was offered last, or empty. */
  #offered = "";
  #expiry: NodeJS.Timeout | undefined;
  #deleted = false;
  #watchers: (() => void)[] = [];

  constructor(runtime: string, settings: Settings) {
    this.#runtime = runtime;
    this.#settings = settings;
    for (const [key, value] of Object.entries(settings.refs)) this.refs[key] = { value, seq: 0 };
  }

  close(): void {
    clearTimeout(this.#expiry);
  }

  /** Settles when something may have changed. */
  changed(): Promise<void> {
    return new Promise((resolve) => this.#watchers.push(resolve));
  }

  /** Runs fn and then hands out what there is to do. */
  #update<T>(fn: () => T): T {
    try {
      return fn();
    } finally {
      this.#dispatch();
      for (const wake of this.#watchers.splice(0)) wake();
    }
  }

  /** An update by a runner, which is refused if its lease is stale. */
  #fenced<T>(l: t.Lease, fn: () => T): T {
    return this.#update(() => {
      this.#check(l);
      return fn();
    });
  }

  /** Refuses a lease that isn't the thread's. */
  #check(l: t.Lease): void {
    const r = this.#runners.get(l.runnerId);
    if (this.#deleted || !r || r.killed || l.thread !== threadId || l.epoch !== this.#epoch || l.runnerId !== this.owner) {
      throw fail("lease_lost", "the lease on the thread is lost");
    }
  }

  turn(id: string): TurnState | undefined {
    return this.#turns.find((turn) => turn.id === id);
  }

  /** The turn the thread is at, if any. */
  get #head(): TurnState | undefined {
    return this.#turns.find((turn) => !turn.end);
  }

  /** Whether the thread's owner has accepted the turn. If not, a running turn has lost its runner. */
  #accepted(turn: TurnState): boolean {
    return turn.status === "running" && this.owner !== "" && turn.epoch === this.#epoch;
  }

  /** The turn that a runner said it runs, or an error if it doesn't run there. */
  #running(id: string): TurnState {
    const turn = this.turn(id);
    if (!turn) throw fail("not_found", `there is no turn ${id}`);
    if (turn.status !== "running") throw invalid(`turn ${id} is ${turn.status}, not running`);
    if (!this.#accepted(turn)) throw invalid(`turn ${id} has not been accepted under this lease`);
    return turn;
  }

  #append(turn: TurnState, stepKey: string, type: string, id: string, data: unknown): void {
    // What a reader gets has been through JSON.
    const json = encodeJSON(data);
    this.events.push({ thread: threadId, seq: this.events.length + 1, turn: turn.id, stepKey, type, id, data: decodeJSON(json), json, time: new Date() });
  }

  #queue(input: Message[]): string {
    const id = `turn-${this.#turns.length + 1}`;
    const runtime = { name: "", version: "", replay: false, steer: false, park: false };
    this.#turns.push({ id, input, status: "queued", epoch: 0n, runtime, attempts: 0, handbacks: 0, cancelled: false, woken: false, steps: [], steer: [] });
    return id;
  }

  #release(): void {
    this.owner = "";
    this.#idle = false;
    this.#offered = "";
    clearTimeout(this.#expiry);
  }

  #renew(): void {
    clearTimeout(this.#expiry);
    this.#expiry = setTimeout(() => this.#update(() => this.#release()), leaseTTL);
  }

  /**
   * Offers the thread to a runner if nobody holds it and there is something to run. If a
   * runner holds it between turns and doesn't know, it is told to ask.
   */
  #dispatch(): void {
    while (!this.#deleted) {
      const turn = this.#head;
      if (!turn || (turn.status === "parked" && !turn.woken && !turn.cancelled)) return;
      if (this.owner) {
        if (this.#idle && turn.id !== this.#offered) this.#runners.get(this.owner)!.notices.push({ wake: threadId });
        return;
      }
      const r = this.#available(turn);
      if (!r && !turn.cancelled) return;
      if (this.#settle(!!r?.runtime!.replay) !== turn) continue;
      this.#epoch++;
      this.owner = r!.id;
      this.#renew();
      r!.notices.push({ offer: this.#offer(turn) });
      return;
    }
  }

  /** Ends every turn that has to end without running, and returns the one the thread is at then, if any. */
  #settle(replay: boolean): TurnState | undefined {
    for (;;) {
      const turn = this.#head;
      if (!turn || this.#accepted(turn)) return turn;
      const lost = turn.status === "running";
      if (turn.cancelled) {
        this.#end(turn, { status: "cancelled", error: "cancelled" });
      } else if (lost && turn.attempts >= maxAttempts) {
        this.#end(turn, { status: "failed", error: `the turn lost its runner ${turn.attempts} times, which is the limit` });
      } else if (lost && !replay) {
        this.#end(turn, { status: "failed", error: "the turn lost its runner and its runtime can't replay" });
      } else {
        return turn;
      }
    }
  }

  /** Finds a runner for a turn. One that has started before resumes only on the same version. */
  #available(turn: TurnState): Runner | undefined {
    return [...this.#runners.values()].find(
      (r) => r.runtime && !r.retired && (turn.status === "queued" || turn.runtime.version === r.runtime.version),
    );
  }

  #start(turn: TurnState, runtime: core.RuntimeInfo): void {
    turn.status = "running";
    turn.epoch = this.#epoch;
    turn.runtime = runtime;
    turn.woken = false;
    turn.attempts++;
    this.#idle = false;
    this.#append(turn, "", "turn.started", "", { attempt: turn.attempts, input: turn.input });
  }

  get #lease(): t.Lease {
    return { thread: threadId, epoch: this.#epoch, runnerId: this.owner };
  }

  #offer(turn: TurnState): t.Offer {
    this.#offered = turn.id;
    return { lease: this.#lease, turn: turn.id, runtime: this.#runtime, ttl: leaseTTL };
  }

  #assignment(turn: TurnState): t.Assignment {
    const { scope } = this.#settings;
    return {
      lease: this.#lease,
      ttl: leaseTTL,
      thread: { id: threadId, scope, runtime: this.#runtime, refs: { ...this.refs }, lastSeq: this.events.length },
      turn: { id: turn.id, input: turn.input },
    };
  }

  /**
   * Notes that the owner holds the thread between turns, and offers it the next one, if there is one.
   * For a call that comes too late, when a turn was accepted already, it changes nothing.
   */
  #next(replay: boolean): t.Offer | undefined {
    const turn = this.#settle(replay);
    if (turn && this.#accepted(turn)) return undefined;
    this.#idle = true;
    return turn && this.#offer(turn);
  }

  #end(turn: TurnState, end: End): void {
    turn.status = end.status;
    turn.end = end;
    this.#append(turn, "", "turn.ended", "", end);
    // Children outlive only a turn that couldn't have waited for them.
    if (turn.runtime.park || end.status !== "done") {
      for (const c of this.children) if (c.turn === turn.id) c.end ??= { status: "cancelled", error: "cancelled" };
    }
    // Nothing that was sent is lost.
    for (const input of turn.steer.splice(0)) this.#queue(input);
  }

  #saveRefs(refs: Record<string, string>): void {
    for (const [key, value] of Object.entries(refs)) this.refs[key] = { value, seq: this.events.length };
  }

  #saveJobs(turn: string, step: string, jobs: t.Job[]): void {
    for (const { queue, kind, data } of jobs) this.jobs.push({ turn, step, queue, kind, data: decodeJSON(data) });
  }

  /** The results of children, or undefined if not all have ended. */
  #joined(ids: string[]): unknown[] | undefined {
    const children = ids.map((id) => this.children.find((c) => c.id === id));
    return children.every((c) => c?.end) ? children.map((c) => report(c!)) : undefined;
  }

  // What the test does.

  addRunner(id: string): void {
    this.#update(() => this.#runners.set(id, { id, notices: new Queue(), retired: false, killed: false }));
  }

  retire(id: string, kill: boolean): void {
    this.#update(() => {
      const r = this.#runners.get(id)!;
      r.retired = true;
      r.killed = kill;
      if (kill && this.owner === id) this.#release();
    });
  }

  submit(input: Message[]): string {
    return this.#update(() => this.#queue(input));
  }

  steer(input: Message[]): { turn: string; steered: boolean } {
    return this.#update(() => {
      const turn = this.#head;
      if (turn?.status !== "running" || !turn.runtime.steer) return { turn: this.#queue(input), steered: false };
      turn.steer.push(input);
      return { turn: turn.id, steered: true };
    });
  }

  cancel(id: string): void {
    this.#update(() => {
      const turn = this.turn(id);
      if (!turn || turn.end) return;
      turn.cancelled = true;
      if (this.#accepted(turn)) {
        this.#runners.get(this.owner)!.notices.push({ cancel: { thread: threadId, turn: id } });
      } else {
        this.#end(turn, { status: "cancelled", error: "cancelled" });
      }
    });
  }

  /** The first question of a turn that waits for its answer. */
  openQuestion(id: string): { key: string; question: Question } | undefined {
    const turn = this.turn(id);
    const s = turn?.end ? undefined : turn?.steps.find((s) => s.kind === "ask" && s.state === "begun" && s.answer === undefined);
    return s && { key: s.key, question: s.question! };
  }

  /** Answers a question with JSON. It reports false if no such question waits. */
  answer(id: string, key: string, answer: string): boolean {
    return this.#update(() => {
      const turn = this.turn(id);
      const s = turn?.end ? undefined : turn?.steps.find((s) => s.key === key);
      if (s?.kind !== "ask" || s.state !== "begun" || s.answer !== undefined) return false;
      s.answer = answer;
      turn!.woken = true;
      return true;
    });
  }

  /** Reports false if there is no such child that still runs. */
  endChild(id: string, end: End): boolean {
    return this.#update(() => {
      const c = this.children.find((c) => c.id === id);
      if (!c || c.end) return false;
      c.end = end;
      const parent = this.turn(c.turn)!;
      if (!parent.runtime.park) {
        this.#queue([{ role: "child", text: encodeJSON(report(c)) }]);
      } else if (parent.steps.some((s) => s.kind === "join" && s.state === "begun" && this.#joined(s.join))) {
        parent.woken = true;
      }
      return true;
    });
  }

  /** Deletes the thread, if it is still there, and tells a runner. */
  delete(): void {
    this.#update(() => {
      this.#deleted = true;
      this.#release();
      const deleted = { id: 1n, take: "1", thread: threadId, runtime: this.#runtime, scope: this.#settings.scope, refs: this.refs };
      for (const r of this.#runners.values()) if (r.runtime && !r.retired) r.notices.push({ deleted });
    });
  }

  /** Says where things stand, for a test that failed. */
  describe(): string {
    const lines = [`held by "${this.owner}" under epoch ${this.#epoch}`];
    for (const turn of this.#turns) lines.push(`${turn.id}: ${turn.status} ${turn.end?.error ?? ""}`);
    for (const e of this.events.slice(-20)) lines.push(`${e.seq} ${e.turn} ${e.type} ${e.stepKey} ${encodeJSON(e.data)}`);
    return lines.join("\n");
  }

  // What the runner calls.

  async *work(signal: AbortSignal, hello: t.Hello): AsyncIterable<Notice> {
    const r = this.#runners.get(hello.runnerId);
    if (!r) throw fail("denied", "unknown runner");
    yield {};
    this.#update(() => (r.runtime = hello.runtimes[0]!));
    for (;;) {
      const n = await r.notices.next(signal);
      if (!n) return;
      yield n;
    }
  }

  async beginStep(l: t.Lease, { turn: id, key, step: spec, rerun = false }: t.Begin): Promise<t.Outcome> {
    return this.#fenced(l, () => {
      const turn = this.#running(id);
      if (!key) throw invalid("a step needs a key");
      if (spec.kind === "step" && !["pure", "idempotent", "once"].includes(spec.effect)) {
        throw invalid(`step "${key}" needs an effect: pure, idempotent or once`);
      }
      const old = turn.steps.find((s) => s.key === key);
      if (old && old.kind !== spec.kind) {
        throw invalid(
          `step "${key}" was a ${old.kind} step before and is a ${spec.kind} step now; a rerun must ask for the same steps`,
        );
      }
      if (old && old.state !== "begun") return outcome(old);
      const s: StepState = old ?? { key, kind: spec.kind, state: "begun", attempts: 1, epoch: this.#epoch, asked: Date.now(), join: [], text: 0 };
      const o = this.#begin(turn, s, !old, spec, rerun);
      if (!old) turn.steps.push(s);
      return o;
    });
  }

  #begin(turn: TurnState, s: StepState, fresh: boolean, spec: t.Begin["step"], rerun: boolean): t.Outcome {
    const { key } = s;
    switch (spec.kind) {
      case "step":
        if (fresh) s.effect = spec.effect;
        if (s.effect !== spec.effect) throw invalid(`step "${key}" changed its effect between runs`);
        if (s.epoch === this.#epoch && (fresh || !rerun)) return { decision: "run", attempt: s.attempts };
        if (s.effect === "once") {
          s.state = "unknown";
          this.#append(turn, key, "step.unknown", "", {});
          return outcome(s);
        }
        s.epoch = this.#epoch;
        s.attempts++;
        s.text = 0;
        this.#append(turn, key, "step.retried", "", { attempt: s.attempts });
        return { decision: "run", attempt: s.attempts };

      case "ask":
        if (fresh) {
          s.question = decodeJSON(spec.question) as Question;
          this.#append(turn, key, "question", "", { key, question: s.question });
        }
        if (s.answer !== undefined) {
          this.#append(turn, key, "answer", "", { key, answer: decodeExactJSON(s.answer) });
          return finish(s, s.answer);
        }
        if (!turn.runtime.park && Date.now() - s.asked >= this.#settings.askLimit) {
          s.state = "failed";
          s.error = `nobody answered within the limit of ${duration(this.#settings.askLimit)}`;
          this.#append(turn, key, "question.expired", "", { key, error: s.error });
          return outcome(s);
        }
        return this.#park(turn, s);

      case "spawn": {
        const { runtime, bot, input, refs } = spec;
        if (!runtime === !bot) throw invalid(`spawn "${key}" needs a runtime or a bot, and not both`);
        checkRefs(refs);
        const { spawns } = this.#settings;
        if (spawns && runtime !== this.#runtime && !spawns.includes(bot || runtime)) {
          const what = bot ? `the runtime of the bot "${bot}"` : `the runtime "${runtime}"`;
          throw fail("denied", `denied: spawn "${key}": ${what} may not be spawned by this runner`);
        }
        const id = `child-${this.children.length + 1}`;
        const agent = bot ? { bot } : { runtime };
        this.children.push({ id, turn: turn.id, key, ...agent, input: input.map((m) => m.text).join(""), refs });
        this.#append(turn, key, "child.spawned", "", { key, thread_id: id });
        return finish(s, encodeJSON({ thread_id: id }));
      }

      case "join": {
        if (!turn.runtime.park) throw fail("invalid", "this runtime can't park, so it can't join", "child results arrive as a new turn");
        s.join = spec.threads;
        const stranger = s.join.find((id) => !this.children.some((c) => c.id === id));
        if (stranger) throw invalid(`thread ${stranger} is not a child of this one`);
        const results = this.#joined(s.join);
        if (!results) return this.#park(turn, s);
        this.#append(turn, key, "child.joined", "", { results });
        return finish(s, encodeJSON(results));
      }

      case "steer": {
        const input = turn.steer.splice(0).flat();
        if (input.length > 0) this.#append(turn, key, "turn.steered", "", { key, input });
        return finish(s, encodeJSON(input));
      }
    }
  }

  /** Stops a turn, or tells a runtime that can't park to ask again. */
  #park(turn: TurnState, s: StepState): t.Outcome {
    if (!turn.runtime.park) return { decision: "wait", retryAfter: 5 };
    turn.status = "parked";
    turn.attempts = 0;
    turn.handbacks = 0;
    turn.woken = false;
    this.#append(turn, s.key, "turn.parked", "", { on: s.kind, key: s.key });
    this.#release();
    return { decision: "parked" };
  }

  async commitStep(l: t.Lease, c: t.Commit): Promise<void> {
    this.#fenced(l, () => {
      const turn = this.turn(c.turn);
      const s = turn?.steps.find((s) => s.key === c.key);
      if (!turn || s?.kind !== "step") throw invalid(`step "${c.key}" of turn ${c.turn} has not begun`);
      if (s.state !== "begun") return;
      this.#running(c.turn);
      for (const { type } of c.events) {
        if (!type || /^(turn\.|step\.|child\.|question\.|question$|answer$)/.test(type)) {
          throw invalid(`event type "${type}" is empty or one of botcore's own`);
        }
      }
      checkRefs(c.refs);
      checkJobs(c.outbox);
      if ("error" in c.result) {
        s.state = "failed";
        s.error = c.result.error;
      } else {
        finish(s, c.result.value);
      }
      for (const e of c.events) this.#append(turn, s.key, e.type, e.id, decodeExactJSON(e.data));
      this.#saveRefs(c.refs);
      this.#saveJobs(turn.id, s.key, c.outbox);
    });
  }

  async streamText(l: t.Lease, id: string, { key, offset, text, early }: Text): Promise<void> {
    this.#fenced(l, () => {
      const turn = this.turn(id);
      const s = turn?.steps.find((s) => s.key === key);
      if (!turn || !this.#accepted(turn) || s?.state !== "begun") {
        throw invalid("text belongs to a step that has begun and not finished, in a running turn");
      }
      if (early) return;
      if (offset < 0 || offset > s.text) {
        throw invalid(`the text starts at byte ${offset}, and step "${key}" has stored ${s.text}`);
      }
      const bytes = Buffer.from(text);
      if (offset + bytes.length <= s.text) return;
      this.#append(turn, key, "step.text", "", { attempt: s.attempts, offset: s.text, text: bytes.toString("utf8", s.text - offset) });
      s.text = offset + bytes.length;
    });
  }

  /** Starts a turn that was offered, or returns it again to a caller that didn't get the first answer. */
  async acceptTurn(l: t.Lease, { turn: id, runtime }: Accept): Promise<t.Accepted> {
    return this.#fenced(l, () => {
      const turn = this.#settle(runtime.replay);
      if (turn?.id !== id) {
        const offer = this.#next(runtime.replay);
        return offer ? { offer } : {};
      }
      if (!this.#accepted(turn)) {
        if (turn.status !== "queued" && turn.runtime.version !== runtime.version) {
          this.#release();
          throw fail("lease_lost", "the turn started on another version of the runtime");
        }
        this.#start(turn, runtime);
      }
      this.#renew();
      return { assignment: this.#assignment(turn) };
    });
  }

  async endTurn(l: t.Lease, e: t.End): Promise<t.Offer | undefined> {
    return this.#fenced(l, () => {
      // One that has ended may be the turn of a repeated call.
      const turn = this.turn(e.turn)?.end ? this.turn(e.turn)! : this.#running(e.turn);
      if (!turn.end) {
        const { outbox = [] } = e;
        checkJobs(outbox);
        this.#saveJobs(turn.id, "", outbox);
        const end: End = { status: e.status };
        if (e.result !== undefined) end.result = decodeJSON(e.result);
        if (e.error !== undefined) end.error = e.error;
        this.#end(turn, end);
      }
      return this.#next(turn.runtime.replay);
    });
  }

  async nextTurn(l: t.Lease, runtime: core.RuntimeInfo): Promise<t.Offer | undefined> {
    return this.#fenced(l, () => this.#next(runtime.replay));
  }

  async saveRefs(l: t.Lease, { refs, release, unstarted, stopped = "" }: t.Save): Promise<void> {
    this.#fenced(l, () => {
      checkRefs(refs);
      this.#saveRefs(refs);
      if (!release) return;
      const turn = this.turn(unstarted || stopped);
      if (turn && this.#accepted(turn) && turn.handbacks < maxHandbacks) {
        if (unstarted && turn.steps.length === 0) {
          this.#append(turn, "", "turn.requeued", "", { attempt: turn.attempts });
          turn.status = "queued";
        }
        turn.attempts--;
        turn.handbacks++;
      }
      this.#release();
    });
  }

  async heartbeat(leases: t.Lease[]): Promise<t.LeaseState[]> {
    return leases.map((l) => {
      try {
        return this.#fenced(l, () => {
          const turn = this.#head;
          // Nobody waits for ever for a runner that doesn't accept.
          const renew = this.#idle || (turn !== undefined && this.#accepted(turn));
          if (renew) this.#renew();
          return state(l.thread, {
            notRenewed: !renew,
            waiting: this.#idle && turn !== undefined,
            cancelled: turn?.cancelled && this.#accepted(turn) ? turn.id : "",
          });
        });
      } catch {
        return state(l.thread, { lost: true });
      }
    });
  }

  async deletionDone(): Promise<void> {
    this.#update(() => (this.cleaned = true));
  }

  /**
   * Reads as botcore lets a runner's token: under a lease, the thread itself and its
   * children. The thread here has no parent.
   */
  async listEvents(lease: t.Lease | undefined, thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }> {
    if (!lease) throw fail("denied", "a runner token reads events only under a lease");
    if (after < 0 || limit < 0) throw invalid("after_seq and limit can't be negative");
    this.#check(lease);
    if (thread !== threadId) {
      if (!this.children.some((c) => c.id === thread)) throw fail("not_found", `there is no thread "${thread}"`);
      return { events: [], lastSeq: 0 }; // the children here have no log
    }
    const size = limit > 0 && limit < eventsPage ? limit : eventsPage;
    return { events: this.events.slice(after, after + size), lastSeq: this.events.length };
  }
}

function outcome(s: StepState): t.Outcome {
  if (s.state === "unknown") return { decision: "unknown" };
  if (s.state === "failed") return { decision: "done", result: { error: s.error ?? "" } };
  return { decision: "done", result: { value: s.json ?? "" } };
}

function finish(s: StepState, json: string): t.Outcome {
  s.state = "done";
  s.json = json;
  s.result = decodeJSON(json);
  return outcome(s);
}

/** How a parent learns of a child's end. */
function report(c: ChildState): unknown {
  return { thread_id: c.id, ...c.end };
}

function checkJobs(jobs: t.Job[]): void {
  if (jobs.some((j) => !j.queue)) throw invalid("a job needs a queue");
}

function checkRefs(refs: Record<string, string>): void {
  for (const [key, value] of Object.entries(refs)) {
    const size = Buffer.byteLength(value);
    if (size > maxRefBytes) throw invalid(`ref "${key}" is ${size} bytes; the limit is ${maxRefBytes}`);
  }
}
