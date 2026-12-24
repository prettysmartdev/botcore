import { BotcoreError } from "./errors.js";

// JSON leaves and enters the SDK here, and only here, so that botcore stores the
// same bytes for a value whichever SDK it came from. The Go SDK's encoder,
// encoding/json, is the reference.

// Node 21 and later have both. An older browser gives no source, and a large integer is
// rounded there. TypeScript's library doesn't know them yet.
const JSONText = JSON as unknown as {
  rawJSON(text: string): unknown;
  parse(text: string, reviver: (key: string, value: unknown, context?: { source?: string }) => unknown): unknown;
};

const minInt64 = -(2n ** 63n);
const maxUint64 = 2n ** 64n - 1n;

const escapes: Record<string, string> = {
  "<": "\\u003c",
  ">": "\\u003e",
  "&": "\\u0026",
  "\u2028": "\\u2028",
  "\u2029": "\\u2029",
};

/**
 * Encodes a value as JSON.
 *
 * - A bigint becomes a number, with all its digits. It has to fit in 64 bits.
 * - Bytes become a string in base64.
 * - undefined becomes null at the top, and is left out of an object.
 * - What JSON can't carry is an error with the code `invalid`: NaN, infinities,
 *   functions, symbols, maps, sets and cycles. JSON.stringify would drop most of
 *   them without a word.
 */
export function encodeJSON(value: unknown): string {
  return encodePlainJSON(value).replace(/[<>&\u2028\u2029]/g, (c) => escapes[c]!);
}

/** encodeJSON for a reader of text, such as a model: it escapes only what JSON itself asks for. */
export function encodePlainJSON(value: unknown): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(value === undefined ? null : value, function (this: unknown, key: string, now: unknown) {
      // `now` is what toJSON returned, which a Buffer has too.
      return replace((this as Record<string, unknown>)[key], now);
    });
  } catch (err) {
    if (err instanceof BotcoreError) throw err;
    throw new BotcoreError("invalid", err instanceof Error ? err.message : String(err), "", { cause: err });
  }
  if (text === undefined) throw unsupported(typeof value);
  // JSON.stringify writes \ud800 to \udfff only for half of a surrogate pair,
  // which no database takes.
  return text.replace(/\\(?:u[dD][89a-fA-F][0-9a-fA-F]{2}|.)/g, (m) => (m.length > 2 ? "\ufffd" : m));
}

function replace(original: unknown, value: unknown): unknown {
  if (original instanceof Uint8Array) {
    return Buffer.from(original.buffer, original.byteOffset, original.byteLength).toString("base64");
  }
  switch (typeof value) {
    case "bigint":
      if (value < minInt64 || value > maxUint64) {
        throw new BotcoreError("invalid", `the bigint ${value} doesn't fit in 64 bits`, "send it as a string");
      }
      return JSONText.rawJSON(value.toString());
    case "number":
      if (!Number.isFinite(value)) throw unsupported(String(value));
      return Object.is(value, -0) ? JSONText.rawJSON("-0") : value;
    case "function":
    case "symbol":
      throw unsupported(`a ${typeof value}`);
    case "object":
      if (value instanceof Map || value instanceof Set) {
        throw unsupported(`a ${value.constructor.name}`);
      }
  }
  return value;
}

function unsupported(what: string): BotcoreError {
  return new BotcoreError("invalid", `JSON can't carry ${what}`);
}

/**
 * Decodes JSON. An integer that a number can't hold exactly, so one beyond
 * Number.MAX_SAFE_INTEGER, comes back as a bigint if it fits in 64 bits.
 * Everything else is as with JSON.parse.
 */
export function decodeJSON(text: string): unknown {
  // The reviver is slow, and hardly ever needed.
  if (!/\d{16}/.test(text)) return JSON.parse(text);
  return JSONText.parse(text, (_key, value, context) => {
    if (typeof value !== "number" || Number.isSafeInteger(value) || !/^-?\d+$/.test(context?.source ?? "")) return value;
    const exact = BigInt(context!.source!);
    return exact < minInt64 || exact > maxUint64 ? value : exact;
  });
}

/**
 * Decodes JSON that is passed on and not worked with: a number that would be written
 * differently afterwards, such as 1.50, is kept as it was. encodeJSON writes it back, and
 * everything else sees an object without a prototype. For the rest it is JSON.parse.
 */
export function decodeExactJSON(text: string): unknown {
  if (!/\d[.eE]|\d{16}|-0/.test(text)) return JSON.parse(text);
  return JSONText.parse(text, (_key, value, { source } = {}) =>
    typeof value === "number" && source !== undefined && String(value) !== source ? JSONText.rawJSON(source) : value,
  );
}
