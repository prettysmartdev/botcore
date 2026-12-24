import { decodeExactJSON, encodeJSON, encodePlainJSON, errorText, toError } from "../core/index.js";
import type { Endpoint } from "./config.js";
import { failure, fields, listField, stringField } from "./items.js";
import type { Raw } from "./items.js";

// Bounds what one model call may send, so that a broken endpoint can't fill the runner's memory.
const maxResponse = 256 * 2 ** 20;
const maxErrorBody = 64 * 2 ** 10;
// What a timer of Node can hold.
const maxTimer = 2 ** 31 - 1;

/** What a {@link ModelCallError} is made of. */
interface ErrorFields {
  type: string;
  code: string;
  param: string;
  detail: string;
}

/** A failure the endpoint reported, or a response it didn't finish. */
export class ModelCallError extends Error {
  override readonly name = "ModelCallError";
  /** The HTTP status, or 0 if the failure came in the stream. */
  readonly status: number;
  /** The endpoint's own, and empty if it sent none, as are `code` and `param`. */
  readonly type: string;
  /** For a response that stopped early, this is "incomplete". */
  readonly code: string;
  readonly param: string;
  /** The endpoint's message. `message` has the rest too. */
  readonly detail: string;

  /** @internal */
  constructor({ type = "", code = "", param = "", detail = "" }: Partial<ErrorFields>, status = 0) {
    const label = code || type;
    super(
      "openresponses: the model call failed" +
        (status ? ` with status ${status}` : "") +
        (label && ` (${label})`) +
        (detail && `: ${detail}`),
    );
    this.status = status;
    this.type = type;
    this.code = code;
    this.param = param;
    this.detail = detail;
  }
}

/** A finished response object, and what came with it. */
export interface Response {
  id: string;
  model: string;
  output: Raw[];
  usage: unknown;
  extensions: Extension[];
}

/** A stream event the protocol doesn't define. */
interface Extension {
  type: string;
  data: unknown;
}

/**
 * Replaces NUL characters, which botcore's database can't store. A tool that has done its work must
 * not lose its result to one.
 */
export const clean = (s: string) => s.replaceAll("\0", "\ufffd");

/**
 * Makes one model call. It passes text on as it arrives, and returns only a response that is
 * complete.
 */
export async function request(to: Endpoint, items: Raw[], signal: AbortSignal, text: (chunk: string) => void): Promise<Response> {
  const body = `${to.base.slice(0, -1)},"input":${encodeJSON(items)}}`;
  const stall = new AbortController();
  const timer =
    to.stallTimeout <= maxTimer
      ? setTimeout(() => stall.abort(new Error(`openresponses: the endpoint sent nothing for ${duration(to.stallTimeout)}`)), to.stallTimeout)
      : undefined;
  const either = AbortSignal.any([signal, stall.signal]);
  try {
    return await exchange(to, body, either, () => timer?.refresh(), text);
  } catch (err) {
    either.throwIfAborted(); // then its reason says more
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

/** Writes a time as Go does: 50ms, 5m0s. */
function duration(ms: number): string {
  if (ms < 1000) return `${ms}ms`;
  const [h, m, s] = [Math.floor(ms / 3_600_000), Math.floor(ms / 60_000) % 60, (ms % 60_000) / 1000];
  return `${h ? `${h}h` : ""}${h || m ? `${m}m` : ""}${s}s`;
}

async function exchange(to: Endpoint, body: string, signal: AbortSignal, alive: () => void, text: (chunk: string) => void): Promise<Response> {
  let res;
  try {
    res = await to.fetch(to.url, { method: "POST", headers: to.headers, body, signal });
  } catch (err) {
    throw failure("calling the model", explained(err));
  }
  if (res.status !== 200) throw await readHTTPError(res);
  if (/^\s*application\/json\s*(;|$)/i.test(res.headers.get("Content-Type") ?? "")) {
    // An endpoint that can't stream may answer with the response itself.
    let raw = "";
    for await (const chunk of chunks(res, alive, "the response")) raw += chunk;
    let response: unknown;
    try {
      response = decodeExactJSON(raw);
    } catch (err) {
      throw failure("reading the response", err);
    }
    return finish(response, [], []);
  }
  return readStream(chunks(res, alive, "the stream"), text);
}

/** Node's fetch says only "fetch failed" or "terminated", and has the reason in the cause. */
function explained(err: unknown): Error {
  const { cause } = toError(err);
  if (!(cause instanceof Error)) return toError(err);
  const why = cause.message || String((cause as { code?: unknown }).code ?? cause.name);
  return new Error(`${errorText(toError(err))}: ${why}`, { cause: err });
}

/** Reads a body as text. It reports each sign of life, and fails when too much arrives. */
async function* chunks(res: globalThis.Response, alive: () => void, what: string): AsyncGenerator<string, void, undefined> {
  const decoder = new TextDecoder();
  let left = maxResponse;
  try {
    for await (const bytes of res.body ?? []) {
      alive();
      if ((left -= bytes.length) < 0) throw new Error(`the response has more than ${maxResponse} bytes`);
      yield decoder.decode(bytes, { stream: true });
    }
    yield decoder.decode();
  } catch (err) {
    throw failure(`reading ${what}`, explained(err));
  }
}

async function readHTTPError(res: globalThis.Response): Promise<ModelCallError> {
  const decoder = new TextDecoder();
  let raw = "";
  let left = maxErrorBody;
  try {
    for await (const bytes of res.body ?? []) {
      raw += decoder.decode(bytes.subarray(0, left), { stream: true });
      if ((left -= bytes.length) <= 0) break;
    }
  } catch {
    // A part of it is better than nothing.
  }
  let e = readError(undefined);
  try {
    e = readError(decodeExactJSON(raw));
  } catch {
    // It isn't JSON, so it is the message.
  }
  return new ModelCallError({ ...e, detail: e.detail || raw.trim() }, res.status);
}

/**
 * Reads an error object, which may be wrapped in {"error": ...}. It takes any type for the fields,
 * because providers differ, and leaves empty what isn't there.
 */
function readError(value: unknown): ErrorFields {
  if (typeof value === "string") return { type: "", code: "", param: "", detail: value };
  let of: Record<string, unknown> = {};
  try {
    of = fields(value);
  } catch {
    // What can't be read stays empty.
  }
  if (typeof of.error === "object" && of.error !== null && !Array.isArray(of.error)) return readError(of.error);
  const str = (v: unknown) => (typeof v === "string" ? v : v === undefined || v === null ? "" : encodePlainJSON(v));
  return {
    type: str(of.type),
    code: str(of.code),
    param: str(of.param),
    detail: str(of.message) || (typeof of.error === "string" ? of.error : ""), // {"error":"text"}
  };
}

/** Reads server-sent events up to the one that ends the response. */
async function readStream(body: AsyncIterable<string>, text: (chunk: string) => void): Promise<Response> {
  const items: { index: number; raw: Raw }[] = [];
  const extensions: Extension[] = [];
  for await (const { name, data } of readEvents(body)) {
    if (data === "[DONE]") break;
    let event: Record<string, unknown>;
    let type: string;
    try {
      event = fields(decodeExactJSON(data));
      type = stringField(event, "type") || name;
    } catch (err) {
      throw failure("a stream event is not a JSON object", err);
    }
    const read = <T>(get: () => T): T => {
      try {
        return get();
      } catch (err) {
        throw failure(`reading a ${type} event`, err);
      }
    };
    switch (type) {
      case "response.output_text.delta":
        text(clean(read(() => stringField(event, "delta"))));
        break;
      case "response.output_item.done": {
        const index = event.output_index ?? 0;
        read(() => {
          if (!Number.isInteger(index)) throw new Error(`"output_index" is not a whole number`);
          if (event.item === undefined) throw new Error("it has no item");
        });
        items.push({ index: index as number, raw: event.item });
        break;
      }
      case "response.completed":
      case "response.failed":
      case "response.incomplete": {
        read(() => {
          if (event.response === undefined) throw new Error("it has no response");
        });
        const response = finish(event.response, items.sort((a, b) => a.index - b.index).map((it) => it.raw), extensions);
        if (type !== "response.completed") throw new ModelCallError({ code: type.slice("response.".length) });
        return response;
      }
      case "error": {
        const e = readError(event);
        if (e.type === "error") e.type = ""; // the type of the event, not of the error
        throw new ModelCallError(e);
      }
      default:
        if (!known.has(type)) extensions.push({ type, data: event });
    }
  }
  throw new Error("openresponses: the stream ended before the response was finished");
}

/**
 * The events of the protocol that need no handling: what they say is repeated in the finished item
 * or response.
 */
const known = new Set([
  "response.created", "response.queued", "response.in_progress",
  "response.output_item.added",
  "response.content_part.added", "response.content_part.done",
  "response.output_text.done", "response.output_text.annotation.added",
  "response.refusal.delta", "response.refusal.done",
  "response.function_call_arguments.delta", "response.function_call_arguments.done",
  "response.reasoning.delta", "response.reasoning.done",
  "response.reasoning_text.delta", "response.reasoning_text.done",
  "response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
  "response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
  "keepalive",
]);

/**
 * Checks the final response object. If it has no output of its own, the items that were streamed are
 * its output.
 */
function finish(raw: unknown, streamed: Raw[], extensions: Extension[]): Response {
  let response: Response, status: string, reason: string, error: unknown;
  try {
    const of = fields(raw);
    const output = listField(of, "output");
    response = {
      id: stringField(of, "id"),
      model: stringField(of, "model"),
      output: output.length > 0 ? output : streamed,
      usage: of.usage ?? undefined,
      extensions,
    };
    status = stringField(of, "status");
    reason = stringField(fields(of.incomplete_details ?? null), "reason");
    error = of.error ?? undefined;
  } catch (err) {
    throw failure("reading the response", err);
  }
  switch (status) {
    case "completed":
    case "": // some endpoints leave it out
      break;
    case "incomplete":
      throw new ModelCallError({ code: status, detail: `the model stopped early: ${reason || "no reason given"}` });
    default: {
      const e = readError(error);
      throw new ModelCallError({ ...e, code: e.code || status });
    }
  }
  if (error !== undefined) throw new ModelCallError(readError(error));
  return response;
}

/**
 * Reads server-sent events and gives those that have data. An event cut off by the end of the stream
 * is dropped, as the format asks.
 */
export async function* readEvents(body: AsyncIterable<string>): AsyncGenerator<{ name: string; data: string }, void, undefined> {
  let name = "";
  let data: string[] = [];
  let line: string[] = []; // the pieces of a line that isn't finished
  for await (const chunk of body) {
    const lines = chunk.split("\n");
    const rest = lines.pop()!;
    for (const end of lines) {
      const whole = [...line, end].join("").replace(/\r$/, "");
      line = [];
      if (whole === "") {
        if (data.length > 0) yield { name, data: data.join("\n") };
        name = "";
        data = [];
        continue;
      }
      const [, field, value = ""] = /^([^:]*)(?:: ?(.*))?$/s.exec(whole)!;
      if (field === "event") name = value; // a comment has an empty field name
      else if (field === "data") data.push(value);
    }
    if (rest) line.push(rest);
  }
}
