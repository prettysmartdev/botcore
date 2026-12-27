import { Code, ConnectError } from "@connectrpc/connect";

import { BotcoreError, findCause, TransportError } from "../core/index.js";
import type { ErrorCode } from "../core/index.js";
import { ErrorCode as Wire, ErrorDetailSchema } from "../gen/botcore/v1/common_pb.js";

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
  [Wire.UNAVAILABLE, "unavailable"],
]);

/**
 * Turns an error from a call into a BotcoreError, a TransportError or, if the
 * caller's signal has ended, its reason.
 */
export function fromConnect(signal: AbortSignal, err: unknown): unknown {
  if (err instanceof ConnectError) {
    const detail = err.findDetails(ErrorDetailSchema)[0];
    // With the signal, the call that botcore did for it is cut short too.
    if (detail && !(detail.code === Wire.UNAVAILABLE && signal.aborted)) {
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
  return !err.isWireError && (err.code === Code.Aborted || cutShort.test(err.rawMessage) || findCause(err, broken) !== undefined);
}

/**
 * What Connect says of a stream that ended before it was complete. A proxy can end one like that, as
 * if it were over. botcore ends each stream with a message that says so.
 */
const cutShort = /^protocol error: (missing EndStreamResponse|incomplete envelope|promised \d+ bytes)/;
