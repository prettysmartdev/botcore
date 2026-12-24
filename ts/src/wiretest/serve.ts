import * as http from "node:http";
import type { AddressInfo } from "node:net";

import type { MessageInitShape } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError } from "@connectrpc/connect";
import type { ConnectRouter } from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";

import { BotcoreError } from "../core/index.js";
import type { ErrorCode, Event } from "../core/index.js";
import { ClientService } from "../gen/botcore/v1/client_pb.js";
import { ErrorCode as Wire, ErrorDetailSchema, TurnStatus } from "../gen/botcore/v1/common_pb.js";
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
  endTurn(lease: t.Lease, e: t.End): Promise<t.Assignment | undefined>;
  nextTurn(lease: t.Lease, n: Next): Promise<t.Assignment | undefined>;
  saveRefs(lease: t.Lease, s: t.Save): Promise<void>;
  heartbeat(leases: t.Lease[]): Promise<t.LeaseState[]>;
  deletionDone(runner: string, id: bigint): Promise<void>;
  /** The one client call that a runner makes, for its history. */
  listEvents(thread: string, after: number, limit: number): Promise<{ events: Event[]; lastSeq: number }>;
}

/** Something to send on a work stream. Without a field, it is a ping. */
export interface Notice {
  assign?: t.Assignment;
  cancel?: { thread: string; turn: string };
  wake?: string;
  deleted?: t.Deletion;
}

/** A piece of a step's text. */
export interface Text {
  key: string;
  offset: number;
  text: string;
}

/** What nextTurn sends: the last turn the runner ran, and the runtime. */
export interface Next {
  last: string;
  runtime: t.RuntimeInfo;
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

/** Serves a backend on a port of its own. seen is called with the headers of every request. */
export async function serve(backend: Backend, seen?: (headers: http.IncomingHttpHeaders) => void): Promise<Served> {
  const handler = connectNodeAdapter({ routes: (router) => routes(router, backend) });
  const server = http.createServer((req, res) => {
    seen?.(req.headers);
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

function routes(router: ConnectRouter, b: Backend): void {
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
      const piece = { key: req.stepKey, offset: Number(req.offset), text: req.text };
      await answer(b.streamText(fromLease(req.lease), req.turnId, piece));
      return {};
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
      const next = { last: req.lastTurnId, runtime: fromRuntime("", req.runtimeVersion, req.capabilities) };
      return toNext(await answer(b.nextTurn(fromLease(req.lease), next)));
    },
    saveRefs: async (req) => {
      await answer(b.saveRefs(fromLease(req.lease), { refs: req.refs, release: req.release, unstarted: req.unstartedTurnId }));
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
          runningTurnId: s.running,
        })),
      };
    },
    deletionDone: async (req) => {
      await answer(b.deletionDone(req.runnerId, req.id));
      return {};
    },
  });
  router.service(ClientService, {
    listEvents: async (req) => {
      const { events, lastSeq } = await answer(b.listEvents(req.threadId, Number(req.afterSeq), req.limit));
      return {
        lastSeq: BigInt(lastSeq),
        events: events.map((e) => ({
          threadId: e.thread,
          seq: BigInt(e.seq),
          turnId: e.turn,
          stepKey: e.stepKey,
          type: e.type,
          id: e.id,
          data: bytes(e.json),
          time: timestampFromDate(e.time),
        })),
      };
    },
  });
}

function fromLease(l: pb.BeginStepRequest["lease"]): t.Lease {
  return { thread: l!.threadId, epoch: l!.epoch, runnerId: l!.runnerId };
}

function fromJob(j: pb.OutboxJob): t.Job {
  return { queue: j.queue, kind: j.kind, data: text(j.data) };
}

function fromRuntime(name: string, version: string, c: pb.Capabilities | undefined): t.RuntimeInfo {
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
        return { kind: "step", effect: pb.Effect[req.step.value ?? 0]!.toLowerCase() as t.Effect };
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

function toAssignment(a: t.Assignment): MessageInitShape<typeof pb.AssignmentSchema> {
  return {
    lease: { threadId: a.lease.thread, epoch: a.lease.epoch, runnerId: a.lease.runnerId },
    leaseTtl: toDuration(a.ttl),
    thread: {
      id: a.thread.id,
      scope: a.thread.scope,
      runtime: a.thread.runtime,
      refs: toRefs(a.thread.refs),
      lastSeq: BigInt(a.thread.lastSeq),
    },
    turn: { id: a.turn.id, input: a.turn.input },
  };
}

function toNext(a: t.Assignment | undefined) {
  return a ? { next: toAssignment(a) } : {};
}

function toResponse(n: Notice): MessageInitShape<typeof pb.WorkResponseSchema> {
  if (n.assign) return { message: { case: "assignment", value: toAssignment(n.assign) } };
  if (n.cancel) return { message: { case: "cancel", value: { threadId: n.cancel.thread, turnId: n.cancel.turn } } };
  if (n.wake) return { message: { case: "wake", value: { threadId: n.wake } } };
  if (n.deleted) {
    const { id, thread, runtime, scope, refs } = n.deleted;
    return { message: { case: "deleted", value: { id, threadId: thread, runtime, scope, refs: toRefs(refs) } } };
  }
  return { message: { case: "ping", value: {} } };
}
