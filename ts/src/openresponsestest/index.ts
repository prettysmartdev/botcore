// A scripted Open Responses endpoint for tests, the same as the Go SDK's openresponsestest. It
// stands in for a model: a script decides each reply from the request alone, so a runner that was
// killed and makes the same request again gets the same reply, down to the ids.
//
// It is stricter than it has to be. A request that a real endpoint would refuse, or one that shows
// a conversation was rebuilt wrongly, gets status 400 and is kept in `problems`.

import { createHash } from "node:crypto";
import * as http from "node:http";
import type { AddressInfo } from "node:net";

import { decodeExactJSON, encodeJSON } from "../core/index.js";

/** Decides what the model replies. It must depend on nothing but the request. */
export type Script = (request: Request) => Reply;

interface Item {
  type?: string;
  id?: string;
  role?: string;
  content?: { type?: string; text?: string }[];
  call_id?: string;
  output?: string;
  encrypted_content?: string;
}

const textOf = (it: Item) => (Array.isArray(it.content) ? it.content : []).map((p) => p.text ?? "").join("");

/** One model call. */
export class Request {
  readonly headers: http.IncomingHttpHeaders;
  /** The path with the query. */
  readonly path: string;
  /** The whole request, as it was sent and decoded. */
  readonly json: string;
  readonly body: { model: string; input: Item[]; tools?: { type: string; name: string }[]; stream?: boolean; store?: boolean };

  constructor(json: string, headers: http.IncomingHttpHeaders, path: string) {
    this.json = json;
    this.headers = headers;
    this.path = path;
    this.body = JSON.parse(json);
  }

  /** The text of the last message from the user. */
  user(): string {
    const last = this.body.input[this.#lastUser()];
    return last ? textOf(last) : "";
  }

  #lastUser(): number {
    return this.body.input.findLastIndex((it) => it.type === "message" && it.role === "user");
  }

  /**
   * How many times the model has already replied since the last message from the user. Steered input is
   * such a message, so it starts again at 0.
   */
  round(): number {
    let n = 0;
    let model = false;
    for (const it of this.body.input.slice(this.#lastUser() + 1)) {
      const output = it.type === "function_call_output";
      if (!output && !model) n++;
      model = !output;
    }
    return n;
  }

  /** The outputs of the tool calls since the last message from the user, in order. */
  outputs(): string[] {
    const since = this.body.input.slice(this.#lastUser() + 1);
    return since.filter((it) => it.type === "function_call_output").map((it) => it.output!);
  }

  /** The conversation in short, one line per item, for comparing. */
  transcript(): string[] {
    return this.body.input.map((it) => {
      if (it.type === "message") return `${it.role}: ${textOf(it)}`;
      return it.type === "function_call_output" ? `output: ${it.output}` : it.type!;
    });
  }
}

/** What the model answers. The items come in the order of the fields. */
export interface Reply {
  /** The summary of a reasoning item with encrypted content. */
  reasoning?: string;
  /** JSON of items that are added as it is. They need an id of their own if any. */
  items?: string[];
  text?: string;
  calls?: Call[];

  /** JSON of stream events sent before the items. */
  events?: string[];
  /** Leaves the output out of the final response, as some endpoints do. */
  bare?: boolean;
  /** Closes the connection in the middle of the stream. */
  cut?: boolean;
  /** Refuses the request with this status, and with text as the message. */
  status?: number;
  /** Ends the stream with response.failed and this message. */
  fail?: string;
  /** Ends the stream with response.incomplete and this reason. */
  incomplete?: string;
}

export interface Call {
  name: string;
  /** Sent as it is. The default is {}. */
  arguments?: string;
  /** The call_id. The default is derived from the request. */
  id?: string;
}

/** Replies with one of the given replies after the other, by Request.round. */
export function rounds(...replies: Reply[]): Script {
  return (r) => replies[r.round()] ?? { status: 418, text: `the script has no reply for round ${r.round()}` };
}

/** The endpoint. It serves POST /responses, and POST /ran, with which a tool reports that it ran. */
export class Endpoint {
  /** The model calls it was sent so far, without the ones it refused as wrong. */
  readonly requests: Request[] = [];
  /** What was wrong with the requests it refused by itself. A test should check that there are none. */
  readonly problems: string[] = [];
  /** How often each key was reported, by tool. It counts outside the runner, so it survives one that is killed. */
  readonly ran = new Map<string, Map<string, number>>();

  readonly #script: Script;
  readonly #server: http.Server;

  private constructor(script: Script) {
    this.#script = script;
    this.#server = http.createServer((req, res) => void this.#serve(req, res));
  }

  static async start(script: Script): Promise<Endpoint> {
    const e = new Endpoint(script);
    await new Promise<void>((resolve) => e.#server.listen(0, "127.0.0.1", resolve));
    return e;
  }

  /** What to give the runtime as its baseUrl. */
  get url(): string {
    return `http://127.0.0.1:${(this.#server.address() as AddressInfo).port}`;
  }

  close(): void {
    this.#server.close();
    this.#server.closeAllConnections();
  }

  async #serve(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const parts: Buffer[] = [];
    try {
      for await (const part of req) parts.push(part);
    } catch {
      return; // the client is gone
    }
    const body = Buffer.concat(parts).toString();
    const { pathname } = new URL(req.url!, "http://localhost");
    if (req.method !== "POST") return refuse(res, 405, "use POST");
    if (pathname.endsWith("/ran")) {
      const { Tool: tool, Key: key } = JSON.parse(body) as { Tool: string; Key: string };
      const keys = this.ran.get(tool) ?? new Map<string, number>();
      this.ran.set(tool, keys.set(key, (keys.get(key) ?? 0) + 1));
      res.writeHead(204).end();
      return;
    }
    if (!pathname.endsWith("/responses")) return refuse(res, 404, "no such path");
    let request: Request;
    try {
      request = new Request(body, req.headers, req.url!);
      examine(request);
    } catch (err) {
      const why = (err as Error).message;
      this.problems.push(why);
      return refuse(res, 400, why);
    }
    this.requests.push(request);
    write(res, request, this.#script(request));
  }
}

/** Tells the endpoint that a tool ran. Call it from the tool, with the call's idempotencyKey. */
export async function report(baseUrl: string, tool: string, key: string, signal: AbortSignal): Promise<void> {
  const res = await fetch(`${baseUrl}/ran`, { method: "POST", body: JSON.stringify({ Tool: tool, Key: key }), signal });
  if (res.status !== 204) throw new Error(`reporting a tool: status ${res.status}`);
}

function refuse(res: http.ServerResponse, status: number, message: string): void {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: { type: "invalid_request_error", code: null, param: null, message } }));
}

/** Checks what an endpoint would. */
function examine({ body }: Request): void {
  if (!body.model) throw new Error("the request has no model");
  if (body.stream !== true) throw new Error("stream is not true");
  if (body.store !== false) throw new Error("store is not false");
  if (!(body.input?.length > 0)) throw new Error("the input is empty");
  const ids = new Set<string>();
  const calls = new Map<string, boolean>(); // whether it has its output
  const unanswered = () => [...calls].find(([, done]) => !done)?.[0];
  for (const [i, it] of body.input.entries()) {
    const id = it.id ?? "";
    if (id && ids.has(id)) throw new Error(`input item ${i} repeats the id "${id}"`);
    ids.add(id);
    const call = it.call_id ?? "";
    switch (it.type) {
      case "message": {
        if (!Array.isArray(it.content)) throw new Error(`the content of input item ${i} can't be read`);
        for (const p of it.content) {
          if ((it.role === "assistant") !== (p.type === "output_text" || p.type === "refusal")) {
            throw new Error(`input item ${i} from the ${it.role} has content of type "${p.type}"`);
          }
        }
        const open = unanswered();
        if (open !== undefined) throw new Error(`a message follows call "${open}", which has no output`);
        break;
      }
      case "function_call":
        if (calls.has(call)) throw new Error(`input item ${i} repeats call "${call}"`);
        calls.set(call, false);
        break;
      case "function_call_output":
        if (!calls.has(call)) throw new Error(`input item ${i} is the output of call "${call}", which isn't there`);
        if (calls.get(call)) throw new Error(`input item ${i} is a second output of call "${call}"`);
        calls.set(call, true);
        break;
      case "reasoning":
        if (it.encrypted_content !== encrypted(id)) throw new Error(`input item ${i} has lost its encrypted content`);
        break;
      case undefined:
      case "":
        throw new Error(`input item ${i} has no type`);
    }
  }
  const open = unanswered();
  if (open !== undefined) throw new Error(`call "${open}" has no output`);
}

const encrypted = (id: string) => `encrypted/${id}`;

/** Writes a value with the fields of its objects in order. */
export function normal(value: unknown): string {
  return encodeJSON(JSON.parse(JSON.stringify(value), (_key, v) => {
    if (typeof v !== "object" || v === null || Array.isArray(v)) return v;
    return Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)));
  }));
}

/**
 * Is the same for the same conversation, however the JSON is written: botcore's database keeps what
 * JSON means, but not the order of its fields.
 */
const hash = (input: unknown) => createHash("sha256").update(normal(input)).digest("hex").slice(0, 16);

function write(res: http.ServerResponse, request: Request, reply: Reply): void {
  if (reply.status) return refuse(res, reply.status, reply.text ?? "");
  const { model, input } = request.body;
  const h = hash(input);
  const items = output(reply, h);

  res.writeHead(200, { "Content-Type": "text/event-stream" });
  let seq = 0;
  const send = (type: string, fields: object) => {
    res.write(`event: ${type}\ndata: ${encodeJSON({ ...fields, type, sequence_number: seq++ })}\n\n`);
  };
  const response = (status: string) => ({ id: `resp_${h}`, object: "response", model, status, output: [] as unknown[] });
  send("response.created", { response: response("in_progress") });
  for (const e of reply.events ?? []) res.write(`data: ${e}\n\n`);
  // A runner has to have read what came before the cut, so it is sent before the connection goes.
  const cut = () => void res.write("", () => setImmediate(() => res.destroy()));
  for (const [i, item] of items.entries()) {
    const it = item as Item;
    send("response.output_item.added", { output_index: i, item });
    if (it.type === "message") {
      for (const delta of textOf(it).split(/(?<= )/)) {
        send("response.output_text.delta", { output_index: i, content_index: 0, item_id: it.id, delta });
      }
    }
    if (reply.cut) return cut();
    send("response.output_item.done", { output_index: i, item });
  }
  if (reply.cut) return cut();
  if (reply.fail) {
    send("response.failed", { response: { ...response("failed"), error: { code: "server_error", message: reply.fail } } });
  } else if (reply.incomplete) {
    send("response.incomplete", { response: { ...response("incomplete"), output: items, incomplete_details: { reason: reply.incomplete } } });
  } else {
    const [read, written] = [input.length, items.length];
    const usage = { input_tokens: read, output_tokens: written, total_tokens: read + written };
    send("response.completed", { response: { ...response("completed"), ...(!reply.bare && { output: items }), usage } });
  }
  res.end("data: [DONE]\n\n");
}

function output({ reasoning, items = [], text, calls = [] }: Reply, h: string): unknown[] {
  const out: unknown[] = [];
  if (reasoning) {
    const id = `rs_${h}`;
    out.push({ type: "reasoning", id, encrypted_content: encrypted(id), summary: [{ type: "summary_text", text: reasoning }] });
  }
  out.push(...items.map(decodeExactJSON));
  if (text) {
    const content = [{ type: "output_text", text, annotations: [] }];
    out.push({ type: "message", id: `msg_${h}`, role: "assistant", status: "completed", content });
  }
  for (const [i, c] of calls.entries()) {
    out.push({
      type: "function_call", id: `fc_${h}_${i}`, status: "completed",
      call_id: c.id ?? `call_${h}_${i}`, name: c.name, arguments: c.arguments ?? "{}",
    });
  }
  return out;
}
