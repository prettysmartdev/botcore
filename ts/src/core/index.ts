export {
  BotcoreError,
  errorText,
  findCause,
  hasCode,
  isPassing,
  isRetryable,
  isUnreachable,
  readError,
  shortError,
  storableText,
  toError,
  TransportError,
} from "./errors.js";
export type { ErrorCode } from "./errors.js";
export { decodeExactJSON, decodeJSON, encodeJSON, encodePlainJSON } from "./json.js";
export { Texts } from "./feed.js";
export type { EarlyText, StepText, Update } from "./feed.js";
export { formatGrant } from "./grant.js";
export type { Grant, Verb } from "./grant.js";
export type {
  ConnectedRunner,
  Effect,
  NameFilter,
  Runtime,
  RuntimeInfo,
  StepStatus,
  StepSummary,
  Tenant,
  ThreadFilter,
  ThreadStatus,
  ThreadSummary,
  TurnStatus,
  TurnSummary,
} from "./lists.js";
export { quote } from "./quote.js";
export { defaultLogger, Log } from "./log.js";
export type { Logger } from "./log.js";
export { parseTraceparent } from "./trace.js";
export { backoff, Bell, duration, moment, now, onAbort, readerDelay, Lifetime, sleep, timer } from "./lifetime.js";
export type { Moment } from "./lifetime.js";

/** One piece of input to a turn. */
export interface Message {
  /** Who is speaking, for example "user". */
  role: string;
  text: string;
}

/** One entry in a thread's append-only log. */
export interface Event {
  thread: string;
  /** The event's place in the thread's log. The numbers have no gaps. */
  seq: number;
  /** The turn it belongs to, or empty. */
  turn: string;
  /** The step that wrote the event, or empty if none did. */
  stepKey: string;
  /**
   * botcore's own when it starts with "turn.", "step.", "question", "answer" or
   * "child.". Every other type belongs to the runtime. Readers should pass over
   * types they don't know.
   */
  type: string;
  /** The runtime's own id for the event, such as a message id, or empty. */
  id: string;
  /** The event's JSON, decoded. It is undefined if the event carries none. */
  data: unknown;
  /**
   * The same JSON as the text botcore sent, for passing it on or measuring it without a
   * change, or empty.
   */
  json: string;
  time: Date;
}

/**
 * Which threads a subscription covers. It is a rule and not a list: a thread that is created
 * later is covered at once.
 *
 * - `thread`: one thread.
 * - `tree`: the root of a tree and every thread below it.
 * - `under`: every thread at or below a path of tiers. The first is the tenant, and there must be one.
 * - `anyOf`: every thread that one of the selectors covers, as one stream.
 */
export type Selector = { thread: string } | { tree: string } | { under: string[] } | { anyOf: Selector[] };
