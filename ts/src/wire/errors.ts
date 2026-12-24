import { Code, ConnectError } from "@connectrpc/connect";

import { BotcoreError, findCause } from "../core/index.js";
import type { ErrorCode } from "../core/index.js";
import { ErrorCode as Wire, ErrorDetailSchema } from "../gen/botcore/v1/common_pb.js";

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
 * refuses is a {@link BotcoreError} instead.
 */
export function isUnreachable(err: unknown): boolean {
  return findCause(err, (e): e is TransportError => e instanceof TransportError) !== undefined;
}

// A code this SDK doesn't know, from a newer botcore, becomes an internal error
// and keeps its message.
const codes = new Map<Wire, ErrorCode>([
  [Wire.LEASE_LOST, "lease_lost"],
  [Wire.PARKED, "parked"],
  [Wire.BUSY, "busy"],
  [Wire.DENIED, "denied"],
  [Wire.NOT_FOUND, "not_found"],
  [Wire.UNSUPPORTED_VERSION, "unsupported_version"],
  [Wire.OUTCOME_UNKNOWN, "outcome_unknown"],
  [Wire.INVALID, "invalid"],
  [Wire.LIMIT_EXCEEDED, "limit_exceeded"],
  [Wire.HAS_CHILDREN, "has_children"],
]);

/**
 * Turns an error from a call into a BotcoreError, a TransportError or, if the
 * caller's signal has ended, its reason.
 */
export function fromConnect(signal: AbortSignal, err: unknown): unknown {
  if (err instanceof ConnectError) {
    const detail = err.findDetails(ErrorDetailSchema)[0];
    if (detail) {
      return new BotcoreError(codes.get(detail.code) ?? "internal", detail.message || err.rawMessage, detail.fix, { cause: err });
    }
  }
  if (signal.aborted) return signal.reason;
  if (!(err instanceof ConnectError)) return new TransportError(err);
  if (err.code === Code.Unavailable || err.code === Code.DeadlineExceeded || isNetwork(err)) {
    return new TransportError(err);
  }
  return new BotcoreError("internal", err.rawMessage, "", { cause: err });
}

/**
 * Reports whether the connection broke, for example while the answer was being
 * read. Node gives such errors a code like ECONNRESET. What botcore sent has none.
 */
function isNetwork(err: ConnectError): boolean {
  const broken = (e: unknown): e is Error =>
    e instanceof Error && !(e instanceof ConnectError) && typeof (e as NodeJS.ErrnoException).code === "string";
  return !err.isWireError && (err.code === Code.Aborted || findCause(err, broken) !== undefined);
}
