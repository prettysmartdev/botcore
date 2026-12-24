import { decodeExactJSON, encodeJSON } from "../core/index.js";

// What an agent sends is stored as the Go SDK stores it. Its JSON goes through here.

const { isRawJSON } = JSON as unknown as { isRawJSON(value: unknown): boolean };

/** Reports whether a value is an object with members, and not a number kept as text. */
export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) && !isRawJSON(value);
}

/** Replaces the zero character and halves of surrogate pairs, which botcore's database can't store. */
export function cleanText(s: string): string {
  return s.replaceAll("\0", "\uFFFD").toWellFormed();
}

/** Does the same in every string of a JSON value. It returns undefined for null. */
export function cleanJSON(value: unknown): unknown {
  return value === null ? undefined : cleanValue(value);
}

function cleanValue(value: unknown): unknown {
  if (typeof value === "string") return cleanText(value);
  if (Array.isArray(value)) return value.map(cleanValue);
  if (!isObject(value)) return value;
  return Object.fromEntries(Object.entries(value).map(([k, v]) => [cleanText(k), cleanValue(v)]));
}

/** cleanJSON for a text. It is empty for null, and otherwise left as it is if it can be. */
export function cleanJSONText(text: string): string {
  if (!text.includes("\\u")) return text === "null" ? "" : text;
  const value = cleanJSON(decodeExactJSON(text));
  return value === undefined ? "" : encodeJSON(sorted(value));
}

/** Orders the members of objects as Go's encoder does. */
export function sorted(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sorted);
  if (!isObject(value)) return value;
  const byBytes = ([a]: [string, unknown], [b]: [string, unknown]) => Buffer.compare(Buffer.from(a), Buffer.from(b));
  return Object.fromEntries(Object.entries(value).sort(byBytes).map(([k, v]) => [k, sorted(v)]));
}

/**
 * Turns a value of ACP's own types into clean JSON. A member that is null means the same as
 * one that isn't there, so it is left out. What an agent adds in _meta is its own business.
 */
export function encodeACP(value: unknown): unknown {
  return cleanJSON(prune(value));
}

function prune(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(prune);
  if (!isObject(value)) return value;
  return Object.fromEntries(
    Object.entries(value).flatMap(([k, v]) => {
      if (v === null || v === undefined) return [];
      if (k === "_meta") return isObject(v) && Object.keys(v).length === 0 ? [] : [[k, v]];
      if (k === "audience" && Array.isArray(v) && v.length === 0) return [];
      return [[k, prune(v)]];
    }),
  );
}

/** Returns the members of a JSON object as the texts they are in it. */
export function members(json: string): Record<string, string> {
  const out: [string, string][] = [];
  let depth = 0;
  let key = "";
  let start = -1; // of the value being read
  for (let i = 0; i < json.length; i++) {
    const c = json[i]!;
    if (c === '"') {
      const from = i++;
      while (i < json.length && json[i] !== '"') i += json[i] === "\\" ? 2 : 1;
      if (depth === 1 && start < 0) key = JSON.parse(json.slice(from, i + 1)) as string;
    } else if (c === ":" && depth === 1 && start < 0) {
      start = i + 1;
    } else if ((c === "," || c === "}") && depth === 1) {
      if (start >= 0) out.push([key, json.slice(start, i).trim()]);
      start = -1;
      if (c === "}") break;
    } else if (c === "{" || c === "[") {
      depth++;
    } else if (c === "}" || c === "]") {
      depth--;
    }
  }
  return Object.fromEntries(out);
}

/** Returns the first bytes of a text, n at most, without a part of a character at the end. */
export function firstBytes(s: string, n: number): string {
  const b = Buffer.from(s);
  if (b.length <= n) return s;
  while (n > 0 && isInside(b[n]!)) n--;
  return b.toString("utf8", 0, n);
}

/** Returns the last bytes of a text, as {@link firstBytes} does the first. */
export function lastBytes(s: string, n: number): string {
  if (n <= 0) return "";
  const b = Buffer.from(s);
  let i = Math.max(b.length - n, 0);
  while (i < b.length && isInside(b[i]!)) i++;
  return b.toString("utf8", i);
}

/** Reports whether a byte carries on a character of UTF-8. */
const isInside = (byte: number) => (byte & 0xc0) === 0x80;
