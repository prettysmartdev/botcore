/**
 * What kind of failure a {@link BotcoreError} is. The set is the same in every
 * botcore SDK.
 *
 * - `lease_lost`: the runner no longer owns the thread. Another owner has it, or
 *   it was deleted.
 * - `parked`: the turn is parked, and will run again when what it waits for has
 *   arrived. A runtime lets this error out of `runTurn`.
 * - `busy`: a queue or tenant limit is reached. Try again later.
 * - `denied`: the token is missing or wrong, or doesn't allow the call.
 * - `not_found`: there is no such thread, turn or question.
 * - `unsupported_version`: botcore doesn't speak this SDK's protocol version.
 * - `outcome_unknown`: a `once` step began and never reported back, so nobody
 *   knows whether its work was done.
 * - `invalid`: the request itself is wrong and a retry won't help.
 * - `limit_exceeded`: a tree limit is reached. A spawn that got this gets it again under
 *   the same key, and can pass under a new one.
 * - `has_children`: a thread with children can only be deleted as a tree.
 * - `internal`: botcore failed. The detail is in its log.
 * - `unavailable`: botcore was reached, but can't do its work right now, for example because it
 *   can't reach its database. Try again later. It isn't known whether the call took effect.
 * - `cancelled`: the turn was cancelled. Only the SDK uses this one: it is the
 *   reason of the turn's signal when that happens.
 */
export type ErrorCode =
  | "lease_lost"
  | "parked"
  | "busy"
  | "denied"
  | "not_found"
  | "unsupported_version"
  | "outcome_unknown"
  | "invalid"
  | "limit_exceeded"
  | "has_children"
  | "internal"
  | "unavailable"
  | "cancelled";

/** A failure botcore reports. Test for one with {@link hasCode}. */
export class BotcoreError extends Error {
  override readonly name = "BotcoreError";
  readonly code: ErrorCode;
  /** What botcore said, without the fix. `message` has both. */
  readonly detail: string;
  /** What the caller can do about it, or empty if there is nothing to suggest. */
  readonly fix: string;

  constructor(code: ErrorCode, detail = "", fix = "", options?: ErrorOptions) {
    const text = detail || code;
    super(fix ? `${text} (${fix})` : text, options);
    this.code = code;
    this.detail = detail;
    this.fix = fix;
  }
}

/** Finds the first error in err and its causes that the test accepts. */
export function findCause<T>(err: unknown, test: (e: unknown) => e is T): T | undefined {
  const seen = new Set<unknown>();
  for (let e = err; e !== undefined && e !== null && !seen.has(e); e = (e as { cause?: unknown }).cause) {
    seen.add(e);
    if (test(e)) return e;
    if (e instanceof AggregateError) {
      for (const inner of e.errors) {
        const found = seen.has(inner) ? undefined : findCause(inner, test);
        if (found !== undefined) return found;
      }
    }
  }
  return undefined;
}

/**
 * Reports whether err, or an error that caused it, is a {@link BotcoreError}
 * with the given code:
 *
 * ```ts
 * try {
 *   await turn.step("pay", "once", pay);
 * } catch (err) {
 *   if (hasCode(err, "outcome_unknown")) return askSomebody();
 *   throw err;
 * }
 * ```
 */
export function hasCode(err: unknown, code: ErrorCode): boolean {
  return findCause(err, (e): e is BotcoreError => e instanceof BotcoreError && e.code === code) !== undefined;
}

/**
 * Makes an Error of whatever was thrown, with a message that is a text and causes that can be read.
 * What is thrown is the app's own, and its getters can throw too. Whoever gets the Error doesn't
 * expect that.
 */
export function toError(thrown: unknown): Error {
  try {
    return readError(thrown);
  } catch {
    return new Error("something was thrown that can't be read as an error");
  }
}

/** Is toError for a caller that says by itself what can't be read: it throws what a getter throws. */
export function readError(thrown: unknown): Error {
  if (!(thrown instanceof Error)) return new Error(String(thrown));
  findCause(thrown, (_): _ is never => false);
  if (typeof thrown.message === "string" && typeof thrown.name === "string") return thrown;
  return new Error(String(thrown.message), { cause: thrown });
}

/** The text that botcore stores for an error. */
export function errorText(err: Error): string {
  return storableText(err.message || err.name);
}

/** How many bytes shortError leaves of a text. */
const shortBytes = 900;

/**
 * Cuts the text of an error that botcore refused, which knows how much it stores and doesn't tell.
 * The start says most, and an error that isn't stored at all makes the work run again. The SDK for
 * Go cuts at the same byte.
 */
export function shortError(text: string): string {
  const bytes = new TextEncoder().encode(text);
  if (bytes.length <= shortBytes) return text;
  // As a stream, it leaves out the half of a character at the end.
  const start = new TextDecoder("utf-8", { ignoreBOM: true }).decode(bytes.subarray(0, shortBytes), { stream: true });
  return `${start}… (cut, it had ${bytes.length} bytes)`;
}

/** Replaces what a database can't store in a text: zero characters, and halves of a character. */
export function storableText(text: string): string {
  return text.toWellFormed().replaceAll("\0", "\ufffd");
}

/**
 * botcore couldn't be reached or the connection broke. It isn't known whether
 * botcore handled the call.
 */
export class TransportError extends Error {
  override readonly name = "TransportError";

  constructor(cause: unknown) {
    super(`can't reach botcore: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
  }
}

/**
 * Reports whether err, or an error that caused it, says that botcore couldn't be reached or that
 * the connection broke. It isn't known whether botcore handled the call. What botcore itself
 * refuses is a {@link BotcoreError} instead, and so is `unavailable`: botcore was reached and its
 * database was not.
 */
export function isUnreachable(err: unknown): boolean {
  return findCause(err, (e): e is TransportError => e instanceof TransportError) !== undefined;
}

/**
 * Reports whether the same call can work later without a change: botcore can't be reached, is
 * `unavailable` or is `busy`. Wait before you try again, longer each time. For every other error, a
 * retry fails the same way.
 *
 * It doesn't say that a retry does no harm. Unless the error is `busy`, the call may have taken
 * effect, so repeat a `submit` only with the same key, and look first before you repeat a `create`,
 * an `answer` or a `delete`.
 */
export function isRetryable(err: unknown): boolean {
  return isPassing(err) || hasCode(err, "busy");
}

/**
 * Reports whether a call that is safe to repeat is repeated after err. `busy` isn't among them: it
 * can last, and the caller has to know. If such a call gives up with one of these errors, it isn't
 * known whether botcore did what it asked for.
 */
export function isPassing(err: unknown): boolean {
  return isUnreachable(err) || hasCode(err, "unavailable");
}
