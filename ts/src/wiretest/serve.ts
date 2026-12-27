import * as http from "node:http";
import type { AddressInfo } from "node:net";

import type { MessageInitShape } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError } from "@connectrpc/connect";
import type { ConnectRouter, ServiceImpl } from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";

import { BotcoreError } from "../core/index.js";
import type * as core from "../core/index.js";
import type { ErrorCode, Event, Update } from "../core/index.js";
import { AnswerRefusal, ClientService, StepStatus, SubmitMode, SubscribeStart, ThreadStatus } from "../gen/botcore/v1/client_pb.js";
import type { Selector, SubscribeResponseSchema } from "../gen/botcore/v1/client_pb.js";
import { ErrorCode as Wire, ErrorDetailSchema, TurnStatus } from "../gen/botcore/v1/common_pb.js";
import type { EventSchema } from "../gen/botcore/v1/common_pb.js";
import * as pb from "../gen/botcore/v1/runtime_pb.js";
import type * as t from "../wire/index.js";

/**
 * What a stand-in does behind the protocol for runners, in plain types. An error it throws
 * reaches the SDK as botcore would send it.
 */
export interface Backend {
  /** Serves one runner's stream until it returns or the signal ends. */
  work(signal: AbortSignal, hello: t.Hello): AsyncIterable<Notice>;
  beginStep(lease: t.Lease, b: t.Begin): Promise<t.Outcome>;
  commitStep(lease: t.Lease, c: t.Commit): Promise<void>;
  streamText(lease: t.Lease, turn: string, text: Text): Promise<void>;
  acceptTurn(lease: t.Lease, a: Accept): Promise<t.Accepted>;
  endTurn(lease: t.Lease, e: t.End): Promise<t.Offer | undefined>;
  nextTurn(lease: t.Lease, runtime: core.RuntimeInfo): Promise<t.Offer | undefined>;
  saveRefs(lease: t.Lease, s: t.Save): Promise<void>;
  heartbeat(leases: t.Lease[]): Promise<t.LeaseState[]>;
  deletionDone(runner: string, id: bigint, take: string): Promise<void>;
  /** The one client call that a runner makes, for its history. An app's has no lease. */
  listEvents(lease: t.Lease | undefined, thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }>;
}

/** What a stand-in does behind the protocol for apps, besides listEvents. */
export interface ClientBackend {
  createThread(n: t.NewThread): Promise<string>;
  submit(s: t.Submit): Promise<t.Submitted>;
  answer(a: Answer): Promise<t.Answered>;
  cancelWork(target: string, id: string): Promise<void>;
  delete(thread: string, tree: boolean): Promise<void>;
  putBot(b: Omit<t.Bot, "version">): Promise<{ bot: t.Bot; created: boolean }>;
  getBot(name: string, version: number): Promise<t.Bot>;
  listThreads(filter: core.ThreadFilter, limit: number, page: string): Promise<{ threads: core.ThreadSummary[]; next: string }>;
  listRunners(limit: number, page: string): Promise<{ runners: core.ConnectedRunner[]; next: string }>;
  listTurns(thread: string, limit: number, page: string): Promise<{ turns: core.TurnSummary[]; next: string }>;
  listTenants(ids: string[], limit: number, page: string): Promise<{ tenants: core.Tenant[]; next: string }>;
  listRuntimes(ids: string[], limit: number, page: string): Promise<{ runtimes: core.Runtime[]; next: string }>;
  /** Serves one reader's stream until it returns, which breaks the connection, or the signal ends. */
  subscribe(signal: AbortSignal, s: t.Subscribe): AsyncIterable<Update>;
}

const refusals = {
  "": AnswerRefusal.UNSPECIFIED,
  answered: AnswerRefusal.ANSWERED,
  expired: AnswerRefusal.EXPIRED,
  turn_ended: AnswerRefusal.TURN_ENDED,
};

/** The answer to a question. answer is JSON. */
export interface Answer {
  thread: string;
  turn: string;
  key: string;
  answer: string;
}

/** Something to send on a work stream. Without a field, it is a ping. */
export interface Notice {
  offer?: t.Offer;
  cancel?: { thread: string; turn: string };
  wake?: string;
  deleted?: t.Deletion;
}

/** A piece of a step's text. */
export interface Text {
  key: string;
  offset: number;
  text: string;
  /** It is only for live readers. */
  early?: true;
}

/** What acceptTurn sends: the turn that was offered, and the runtime that will run it. */
export interface Accept {
  turn: string;
  runtime: core.RuntimeInfo;
}

/** Thrown by a backend, this looks like a transport error to the SDK. */
export const unreachable = new Error("unreachable");
/** This looks like an error that carries no botcore detail. */
export const plain = new Error("something odd");

/** A stand-in that is being served. */
export interface Served {
  url: string;
  close(): Promise<void>;
}

/** Serves a backend on a port of its own, for apps only if it has the calls for them. seen is called with the headers of every request. */
export async function serve(backend: Backend | (Backend & ClientBackend), seen?: (headers: http.IncomingHttpHeaders, path: string) => void): Promise<Served> {
  const handler = connectNodeAdapter({ routes: (router) => routes(router, backend) });
  const server = http.createServer((req, res) => {
    seen?.(req.headers, req.url ?? "");
    handler(req, res);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: () =>
      new Promise((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      }),
  };
}

const codes: Partial<Record<ErrorCode, Wire>> = {
  lease_lost: Wire.LEASE_LOST,
  parked: Wire.PARKED,
  busy: Wire.BUSY,
  denied: Wire.DENIED,
  not_found: Wire.NOT_FOUND,
  unsupported_version: Wire.UNSUPPORTED_VERSION,
  outcome_unknown: Wire.OUTCOME_UNKNOWN,
  invalid: Wire.INVALID,
  limit_exceeded: Wire.LIMIT_EXCEEDED,
  has_children: Wire.HAS_CHILDREN,
  internal: Wire.INTERNAL,
  unavailable: Wire.UNAVAILABLE,
};

function toConnect(err: unknown): unknown {
  if (err === unreachable) return new ConnectError("unreachable", Code.Unavailable);
  if (!(err instanceof BotcoreError)) return new ConnectError((err as Error).message, Code.Unknown);
  // A code that isn't in the list stands for one from a newer botcore.
  const value = { code: codes[err.code] ?? (999 as Wire), message: err.detail, fix: err.fix };
  return new ConnectError(err.detail || err.code, Code.Aborted, undefined, [{ desc: ErrorDetailSchema, value }]);
}

const bytes = (json: string | undefined) => new TextEncoder().encode(json ?? "");
const text = (json: Uint8Array) => new TextDecoder().decode(json);

function routes(router: ConnectRouter, b: Backend | (Backend & ClientBackend)): void {
  /** Turns the errors of a backend into what botcore sends. */
  const answer = async <T>(call: Promise<T>): Promise<T> => {
    try {
      return await call;
    } catch (err) {
      throw toConnect(err);
    }
  };
  router.service(pb.RuntimeService, {
    async *work(req, { signal }) {
      const hello = {
        runnerId: req.runnerId,
        maxTurns: req.maxTurns,
        runtimes: req.runtimes.map((r) => fromRuntime(r.name, r.version, r.capabilities)),
      };
      try {
        for await (const n of b.work(signal, hello)) yield toResponse(n);
      } catch (err) {
        throw toConnect(err);
      }
    },
    beginStep: async (req) => ({ outcome: toOutcome(await answer(b.beginStep(fromLease(req.lease), fromBegin(req)))) }),
    commitStep: async (req) => {
      const { result } = req.result!;
      const commit: t.Commit = {
        turn: req.turnId,
        key: req.key,
        result: result.case === "error" ? { error: result.value.message } : { value: text(result.value!) },
        events: req.events.map((e) => ({ type: e.type, id: e.id, data: text(e.data) })),
        refs: req.refs,
        outbox: req.outbox.map(fromJob),
      };
      await answer(b.commitStep(fromLease(req.lease), commit));
      return {};
    },
    streamText: async (req) => {
      const piece: Text = { key: req.stepKey, offset: Number(req.offset), text: req.text, ...(req.early && { early: true }) };
      await answer(b.streamText(fromLease(req.lease), req.turnId, piece));
      return {};
    },
    acceptTurn: async (req) => {
      const accept = { turn: req.turnId, runtime: fromRuntime("", req.runtimeVersion, req.capabilities) };
      const { assignment, offer } = await answer(b.acceptTurn(fromLease(req.lease), accept));
      return { ...(assignment && { assignment: toAssignment(assignment) }), ...toNext(offer) };
    },
    endTurn: async (req) => {
      const status = TurnStatus[req.status].toLowerCase() as t.End["status"];
      const end: t.End = { turn: req.turnId, status };
      if (req.result.length > 0) end.result = text(req.result);
      if (req.error) end.error = req.error;
      if (req.outbox.length > 0) end.outbox = req.outbox.map(fromJob);
      return toNext(await answer(b.endTurn(fromLease(req.lease), end)));
    },
    nextTurn: async (req) => {
      const runtime = fromRuntime("", req.runtimeVersion, req.capabilities);
      return toNext(await answer(b.nextTurn(fromLease(req.lease), runtime)));
    },
    saveRefs: async (req) => {
      const stopped = req.stoppedTurnId && { stopped: req.stoppedTurnId };
      await answer(b.saveRefs(fromLease(req.lease), { refs: req.refs, release: req.release, unstarted: req.unstartedTurnId, ...stopped }));
      return {};
    },
    heartbeat: async (req) => {
      const states = await answer(b.heartbeat(req.leases.map(fromLease)));
      return {
        leases: states.map((s) => ({
          threadId: s.thread,
          lost: s.lost,
          notRenewed: s.notRenewed,
          cancelledTurnId: s.cancelled,
          waiting: s.waiting,
        })),
      };
    },
    deletionDone: async (req) => {
      await answer(b.deletionDone(req.runnerId, req.id, req.take));
      return {};
    },
  });
  router.service(ClientService, {
    listEvents: async (req) => {
      const { events, lastSeq } = await answer(b.listEvents(req.lease && fromLease(req.lease), req.threadId, Number(req.afterSeq), req.limit));
      return { lastSeq: BigInt(lastSeq), events: events.map(toEvent) };
    },
    ...("subscribe" in b && {
      createThread: async ({ scope, labels, agent }) => {
        const named = (kind: string) => (agent.case === kind ? agent.value! : "");
        return { threadId: await answer(b.createThread({ scope, labels, runtime: named("runtime"), bot: named("bot") })) };
      },
      submit: async ({ threadId, input, key, mode }) => {
        const messages = input.map(({ role, text }) => ({ role, text }));
        const got = await answer(b.submit({ thread: threadId, input: messages, key, steer: mode === SubmitMode.STEER }));
        return { turnId: got.turn, created: got.created, steered: got.steered };
      },
      answer: async (req) => {
        const got = await answer(b.answer({ thread: req.threadId, turn: req.turnId, key: req.key, answer: text(req.answer) }));
        return { accepted: got.accepted, refusal: refusals[got.refusal ?? ""] };
      },
      cancel: async ({ target }) => {
        await answer(b.cancelWork(target.case!, target.value!));
        return {};
      },
      delete: async ({ threadId, tree }) => {
        await answer(b.delete(threadId, tree));
        return {};
      },
      putBot: ({ name, runtime, refs }) => answer(b.putBot({ name, runtime, refs })),
      getBot: async ({ name, version }) => ({ bot: await answer(b.getBot(name, version)) }),
      listThreads: async (req) => {
        const filter: core.ThreadFilter = { runtime: req.runtime, idPrefix: req.idPrefix };
        if (req.under) filter.under = req.under.tiers;
        if (req.status) filter.status = ThreadStatus[req.status].toLowerCase() as core.ThreadStatus;
        const { threads, next } = await answer(b.listThreads(filter, req.limit, req.pageToken));
        return {
          nextPageToken: next,
          threads: threads.map(({ status, runner, created, active, ...t }) => ({
            ...t,
            // Any other name stands for a status of a newer botcore.
            status: status ? (ThreadStatus[status.toUpperCase() as "IDLE"] ?? 99) : ThreadStatus.UNSPECIFIED,
            runnerId: runner,
            createdAt: timestampFromDate(created),
            activeAt: timestampFromDate(active),
          })),
        };
      },
      listRunners: async (req) => {
        const { runners, next } = await answer(b.listRunners(req.limit, req.pageToken));
        return {
          nextPageToken: next,
          runners: runners.map(({ token, runtimes, connected, seen, instance, protocol, ...r }) => ({
            ...r,
            tokenId: token,
            runtimes: runtimes.map(({ name, version, ...capabilities }) => ({ name, version, capabilities })),
            connectedAt: timestampFromDate(connected),
            seenAt: timestampFromDate(seen),
            instanceId: instance,
            protocolVersion: protocol,
          })),
        };
      },
      listTurns: async (req) => {
        const { turns, next } = await answer(b.listTurns(req.threadId, req.limit, req.pageToken));
        // Any name that isn't in the schema stands for one of a newer botcore.
        const named = <V>(of: Record<string, V | string>, name: string) => (name ? (of[name.toUpperCase()] ?? 99) : 0) as V;
        return {
          nextPageToken: next,
          turns: turns.map(({ status, created, started, ended, steps, ...turn }) => ({
            ...turn,
            status: named<TurnStatus>(TurnStatus, status),
            createdAt: timestampFromDate(created),
            ...(started && { startedAt: timestampFromDate(started) }),
            ...(ended && { endedAt: timestampFromDate(ended) }),
            steps: steps.map(({ key, effect, status, attempts, began }) => ({
              key,
              effect: named<pb.Effect>(pb.Effect, effect),
              status: named<StepStatus>(StepStatus, status),
              attempts,
              beganAt: timestampFromDate(began),
            })),
          })),
        };
      },
      listTenants: async (req) => {
        const { tenants, next } = await answer(b.listTenants(req.ids, req.limit, req.pageToken));
        return { tenants, nextPageToken: next };
      },
      listRuntimes: async (req) => {
        const { runtimes, next } = await answer(b.listRuntimes(req.ids, req.limit, req.pageToken));
        return { runtimes, nextPageToken: next };
      },
      async *subscribe({ selector, cursor, start }, { signal }) {
        try {
          const from = { selector: fromSelector(selector!), cursor, beginning: start === SubscribeStart.BEGINNING };
          for await (const u of b.subscribe(signal, from)) yield toUpdate(u);
        } catch (err) {
          throw toConnect(err);
        }
        throw toConnect(unreachable);
      },
    } satisfies Partial<ServiceImpl<typeof ClientService>>),
  });
}

function toEvent(e: Event): MessageInitShape<typeof EventSchema> {
  return {
    threadId: e.thread,
    seq: BigInt(e.seq),
    turnId: e.turn,
    stepKey: e.stepKey,
    type: e.type,
    id: e.id,
    data: bytes(e.json),
    time: timestampFromDate(e.time),
  };
}

function fromSelector({ rule }: Selector): core.Selector {
  switch (rule.case) {
    case "threadId":
      return { thread: rule.value };
    case "treeId":
      return { tree: rule.value };
    case "under":
      return { under: rule.value.tiers };
    default:
      return { anyOf: (rule.value?.selectors ?? []).map(fromSelector) };
  }
}

function toUpdate(u: Update): MessageInitShape<typeof SubscribeResponseSchema> {
  switch (u.type) {
    case "event":
      return { cursor: u.cursor, message: { case: "event", value: toEvent(u.event) } };
    case "text": {
      const { thread, turn, stepKey, attempt, offset, text } = u.text;
      return { message: { case: "earlyText", value: { threadId: thread, turnId: turn, stepKey, attempt, offset: BigInt(offset), text } } };
    }
    case "checkpoint":
      return { cursor: u.cursor, message: { case: "checkpoint", value: { live: u.live } } };
    case "reload":
      return { cursor: u.cursor, message: { case: "reload", value: {} } };
    default:
      // Any other stands for one from a newer botcore.
      return { cursor: (u as { cursor: string }).cursor };
  }
}

function fromLease(l: pb.BeginStepRequest["lease"]): t.Lease {
  return { thread: l!.threadId, epoch: l!.epoch, runnerId: l!.runnerId };
}

function toLease(l: t.Lease) {
  return { threadId: l.thread, epoch: l.epoch, runnerId: l.runnerId };
}

function fromJob(j: pb.OutboxJob): t.Job {
  return { queue: j.queue, kind: j.kind, data: text(j.data) };
}

function fromRuntime(name: string, version: string, c: pb.Capabilities | undefined): core.RuntimeInfo {
  return { name, version, replay: !!c?.replay, steer: !!c?.steer, park: !!c?.park };
}

function fromBegin(req: pb.BeginStepRequest): t.Begin {
  const step = (): t.Begin["step"] => {
    switch (req.step.case) {
      case "ask":
        return { kind: "ask", question: text(req.step.value.question) };
      case "spawn": {
        const { runtime, bot, input, refs } = req.step.value;
        return { kind: "spawn", runtime, bot, input: input.map((m) => ({ role: m.role, text: m.text })), refs };
      }
      case "join":
        return { kind: "join", threads: req.step.value.threadIds };
      case "steer":
        return { kind: "steer" };
      default:
        return { kind: "step", effect: pb.Effect[req.step.value ?? 0]!.toLowerCase() as core.Effect };
    }
  };
  return { turn: req.turnId, key: req.key, step: step(), ...(req.rerun && { rerun: true }) };
}

function toDuration(ms: number) {
  return { seconds: BigInt(Math.floor(ms / 1000)), nanos: Math.round((ms % 1000) * 1e6) };
}

function toOutcome(o: t.Outcome): NonNullable<MessageInitShape<typeof pb.BeginStepResponseSchema>["outcome"]> {
  switch (o.decision) {
    case "run":
      return { case: "run", value: { attempt: o.attempt } };
    case "done":
      return {
        case: "done",
        value: {
          result:
            "error" in o.result
              ? { case: "error", value: { message: o.result.error } }
              : { case: "value", value: bytes(o.result.value) },
        },
      };
    case "unknown":
    case "parked":
      return { case: o.decision, value: {} };
    case "wait":
      return { case: "wait", value: { retryAfter: toDuration(o.retryAfter) } };
    case "other":
      return { case: undefined };
  }
}

function toRefs(refs: Record<string, t.Ref>) {
  return Object.fromEntries(Object.entries(refs).map(([k, r]) => [k, { value: r.value, seq: BigInt(r.seq) }]));
}

function toOffer(o: t.Offer): MessageInitShape<typeof pb.TurnOfferSchema> {
  return { lease: toLease(o.lease), turnId: o.turn, runtime: o.runtime, leaseTtl: toDuration(o.ttl) };
}

function toAssignment(a: t.Assignment): MessageInitShape<typeof pb.AssignmentSchema> {
  return {
    lease: toLease(a.lease),
    leaseTtl: toDuration(a.ttl),
    thread: {
      id: a.thread.id,
      scope: a.thread.scope,
      runtime: a.thread.runtime,
      refs: toRefs(a.thread.refs),
      lastSeq: BigInt(a.thread.lastSeq),
    },
    turn: {
      id: a.turn.id,
      input: a.turn.input,
      attempt: a.turn.attempt ?? 0,
      ...(a.turn.trace && { trace: { traceparent: a.turn.trace.parent, tracestate: a.turn.trace.state } }),
      ...(a.turn.runtimeId && { runtimeId: a.turn.runtimeId }),
      ...(a.turn.tenantId && { tenantId: a.turn.tenantId }),
    },
  };
}

function toNext(o: t.Offer | undefined) {
  return o ? { offer: toOffer(o) } : {};
}

function toResponse(n: Notice): MessageInitShape<typeof pb.WorkResponseSchema> {
  if (n.offer) return { message: { case: "offer", value: toOffer(n.offer) } };
  if (n.cancel) return { message: { case: "cancel", value: { threadId: n.cancel.thread, turnId: n.cancel.turn } } };
  if (n.wake) return { message: { case: "wake", value: { threadId: n.wake } } };
  if (n.deleted) {
    const { id, take, thread, runtime, scope, refs } = n.deleted;
    return { message: { case: "deleted", value: { id, take, threadId: thread, runtime, scope, refs: toRefs(refs) } } };
  }
  return { message: { case: "ping", value: {} } };
}
