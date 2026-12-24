import { encodeJSON } from "../core/index.js";
import type { Event, Update } from "../core/index.js";

// The native format, byte for byte as aspec/architecture/apis.md has it. The BFF of every SDK
// writes the same.

/** Takes the white space between the tokens out of a JSON text, and escapes what encodeJSON does. */
export function compactJSON(json: string): string {
  // A string is matched as a whole, so that what is in it stays.
  return json
    .replace(/"[^"\\]*(?:\\.[^"\\]*)*"|[ \t\r\n]+/g, (token) => (token.startsWith('"') ? token : ""))
    .replace(/[<>&\u2028\u2029]/g, (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);
}

export function eventJSON(e: Event): string {
  const fields = [`"thread":${encodeJSON(e.thread)}`, `"seq":${e.seq}`];
  const optional = (name: string, value: string) => {
    if (value) fields.push(`"${name}":${encodeJSON(value)}`);
  };
  optional("turn", e.turn);
  optional("step_key", e.stepKey);
  fields.push(`"type":${encodeJSON(e.type)}`);
  optional("id", e.id);
  if (e.json) fields.push(`"data":${compactJSON(e.json)}`);
  fields.push(`"time":"${e.time.toISOString()}"`);
  return `{${fields.join(",")}}`;
}

export interface Problem {
  code: string;
  message: string;
}

/** How many seconds a browser is asked to wait after a status, or 0. Many readers wait longer, each a random time. */
export const retryAfter = (status: number) => (status === 429 || status === 503 ? 1 : 0);

/** One server-sent event for an update of a subscription. */
export function frame(u: Update): string {
  switch (u.type) {
    case "event":
      return sse(u.event.type === "step.retried" ? "void" : "event", eventJSON(u.event), u.cursor);
    case "text": {
      const { thread, turn, stepKey, attempt, offset, text } = u.text;
      return sse("text", encodeJSON({ thread, turn, step_key: stepKey, attempt, offset, text }));
    }
    case "checkpoint":
      return sse("checkpoint", encodeJSON({ live: u.live }), u.cursor);
    case "reload":
      return sse("reload", "{}", u.cursor);
  }
}

/**
 * The last server-sent event of a stream that ended with an error. It says what the answer to a
 * request would, so that a browser knows whether to come back.
 */
export function endFrame({ code, message }: Problem, status: number): string {
  const later = retryAfter(status);
  return sse("end", encodeJSON({ code, message, status, ...(later && { retry_after: later }) }));
}

/** The end of a stream whose browser has to log in. */
export const loggedOut = endFrame({ code: "denied", message: "there is no login" }, 401);

/** A comment, which every reader passes over. */
export const heartbeat = ": ping\n\n";

function sse(name: string, data: string, id?: string): string {
  return `${id === undefined ? "" : `id: ${id}\n`}event: ${name}\ndata: ${data}\n\n`;
}
