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

/** Makes an Error of whatever was thrown. */
export function toError(thrown: unknown): Error {
  return thrown instanceof Error ? thrown : new Error(String(thrown));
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
