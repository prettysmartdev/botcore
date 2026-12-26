/** A span somewhere else, as the header "traceparent" names it. */
export interface RemoteSpan {
  traceId: string;
  spanId: string;
  traceFlags: number;
}

/** Reads a traceparent as the W3C defines it. What is none gives undefined, as its rules say. */
export function parseTraceparent(header: string): RemoteSpan | undefined {
  const [, version, traceId = "", spanId = "", flags = "", more] = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$/.exec(header) ?? [];
  if (!version || version === "ff" || (version === "00" && more !== undefined)) return undefined;
  if (/^0+$/.test(traceId) || /^0+$/.test(spanId)) return undefined;
  return { traceId, spanId, traceFlags: parseInt(flags, 16) & 3 };
}
