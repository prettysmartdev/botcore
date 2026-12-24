export { BotcoreError, errorText, findCause, hasCode, shortError, storableText, toError } from "./errors.js";
export type { ErrorCode } from "./errors.js";
export { decodeExactJSON, decodeJSON, encodeJSON, encodePlainJSON } from "./json.js";
export { Texts } from "./feed.js";
export type { EarlyText, StepText, Update } from "./feed.js";
export { formatGrant } from "./grant.js";
export type { Grant, Verb } from "./grant.js";
export { quote } from "./quote.js";
export { defaultLogger, Log } from "./log.js";
export type { Logger } from "./log.js";
export { backoff, Bell, duration, now, onAbort, readerDelay, Scope, sleep, timer } from "./scope.js";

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
