import type { Client, Grant, Selector } from "../client/index.js";
import { BotcoreError, decodeExactJSON, defaultLogger, encodeJSON } from "../core/index.js";
import type { Logger } from "../core/index.js";
import { eventJSON } from "./format.js";
import type { Problem } from "./format.js";
import { eventStream } from "./stream.js";

const maxBody = 1 << 20;

/** What a BFF needs from its app. C is what the app gives along with a request, if anything. */
export interface Config<C = undefined> {
  /**
   * Makes the calls to botcore. Give it a service token whose grant is the most that any user of
   * the app may do, because botcore holds every grant from `login` to that.
   */
  client: Client;
  /**
   * Turns the app's own login into a grant: what the user who sent the request may do. Without
   * one, the request is refused. It is called for each request, and never gets to see a grant
   * that the browser asks for, because browsers can't. `context` is what `handle` got.
   *
   * If it throws a {@link BotcoreError}, the browser gets its code and message, for example of
   * `new BotcoreError("denied", "your trial is over")`. Of any other error, also one that a
   * BotcoreError caused, it only learns that there was one. The same goes for a grant that can't
   * be one: without a scope or verbs, or with an empty tier or an unknown verb.
   */
  login(request: Request, context: C): Grant | null | undefined | Promise<Grant | null | undefined>;
  /** The prefix of the paths, such as "/botcore". It is empty by default. */
  path?: string | undefined;
  /**
   * How long a stream of events lasts, in milliseconds, before the browser has to come back and
   * the login is asked again. Nothing is lost then. The default is 10 minutes.
   */
  maxStreamAge?: number | undefined;
  /** How long a stream may be quiet before it gets a heartbeat, in milliseconds. The default is 15 seconds. */
  heartbeat?: number | undefined;
  logger?: Logger | undefined;
}

/** What is wrong with a request, and the status that says so. */
class Refusal extends Error {
  constructor(
    readonly status: number,
    readonly problem: Problem,
    readonly headers: Record<string, string> = {},
  ) {
    super(problem.message);
  }
}

const invalid = (message: string, status = 400) => new Refusal(status, { code: "invalid", message });

const statuses: Record<string, number> = { invalid: 400, denied: 403, not_found: 404, busy: 429, internal: 500 };

type Call = (client: Client, id: string, request: Request, url: URL, grant: Grant) => Promise<Response>;

/** Every path of a BFF. A group in the pattern is the id of a thread or a turn. */
const routes: [method: string, path: RegExp, call: Call | "events"][] = [
  ["GET", /^\/events$/, "events"],
  ["GET", /^\/threads\/([^/]+)\/events$/, page],
  ["POST", /^\/threads\/([^/]+)\/submit$/, submit],
  ["POST", /^\/threads\/([^/]+)\/answer$/, answer],
  ["POST", /^\/threads\/([^/]+)\/cancel$/, cancelThread],
  ["POST", /^\/turns\/([^/]+)\/cancel$/, cancelTurn],
];

/**
 * The backend of a front end: it takes the requests of browsers on the app's own origin, and
 * sends them to botcore under a grant that comes from the app's login. It has no framework:
 * `handle` takes a standard Request and returns a Response.
 */
export class Bff<C = undefined> {
  readonly #config: Config<C>;
  readonly #path: string;
  readonly #log: Logger;

  constructor(config: Config<C>) {
    this.#config = config;
    this.#path = (config.path ?? "").replace(/\/+$/, "");
    this.#log = config.logger ?? defaultLogger;
  }

  /**
   * Returns a client that may do what the user who sent the request may, or undefined if there is
   * no login. The BFF for Go has the error `core.ErrDenied` then. It is for the app's own
   * endpoints, for example to create a thread.
   */
  async client(request: Request, ...[context]: C extends undefined ? [context?: C] : [context: C]): Promise<Client | undefined> {
    return (await this.#login(request, context as C))?.client;
  }

  async #login(request: Request, context: C): Promise<{ client: Client; grant: Grant } | undefined> {
    const grant = await this.#config.login(request, context);
    if (!grant) return undefined;
    try {
      check(grant);
      return { client: this.#config.client.withGrant(grant), grant };
    } catch (err) {
      // The app is wrong here, and not the browser.
      throw new Error("login returned something that is no grant", { cause: err });
    }
  }

  /**
   * Answers a request. It never throws.
   *
   * A Request has its path with segments like ".." resolved already, and says nothing of a
   * connection. So with a server other than {@link nodeHandler}, it is up to that server to refuse
   * such paths, and to close the connection of a browser that takes nothing.
   */
  async handle(request: Request, ...[context]: C extends undefined ? [context?: C] : [context: C]): Promise<Response> {
    try {
      return await this.#route(request, context as C);
    } catch (err) {
      const { status, problem, headers } = this.#refusal(err);
      return json(`{"error":${encodeJSON({ code: problem.code, message: problem.message })}}`, status, headers);
    }
  }

  async #route(request: Request, context: C): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname.startsWith(`${this.#path}/`) ? url.pathname.slice(this.#path.length) : "";
    // First of all, because Go's net/http does this before any handler is asked.
    if (/%(?![0-9a-f]{2})/i.test(url.pathname)) throw invalid("the path is not percent-encoded text");
    const found = routes.find(([, pattern]) => pattern.test(path));
    if (!found) throw new Refusal(404, { code: "not_found", message: "there is no such path" });
    const [method, pattern, call] = found;
    if (request.method !== method) {
      throw new Refusal(405, { code: "not_found", message: `this path takes ${method}` }, { Allow: method });
    }
    let login;
    try {
      login = await this.#login(request, context);
    } catch (err) {
      if (err instanceof BotcoreError) throw err;
      throw new Error("the login failed", { cause: err }); // also if it could not reach botcore
    }
    if (!login) throw new Refusal(401, { code: "denied", message: "there is no login" });
    const { client, grant } = login;
    if (call !== "events") return call(client, unescape(pattern.exec(path)![1]!), request, url, grant);

    const query = parameters(url);
    return eventStream(client, selector(query, grant), {
      cursor: request.headers.get("Last-Event-ID") || query.get("cursor") || "",
      start: start(query.get("start")),
      signal: request.signal,
      maxAge: this.#config.maxStreamAge ?? 10 * 60_000,
      heartbeat: this.#config.heartbeat ?? 15_000,
      problem: (err) => this.#refusal(err).problem,
    });
  }

  /** Says what a browser is told about an error, and logs what it isn't told. */
  #refusal(err: unknown): Refusal {
    if (err instanceof Refusal) return err;
    if (err instanceof BotcoreError && err.code !== "internal") {
      return new Refusal(statuses[err.code] ?? 409, { code: err.code, message: err.detail || err.code });
    }
    this.#log.error("a request of a browser failed", { error: err });
    if (err instanceof Error && err.name === "TransportError") {
      return new Refusal(503, { code: "unavailable", message: "botcore can't be reached" });
    }
    return new Refusal(500, { code: "internal", message: "internal error" });
  }
}

const verbs: readonly unknown[] = ["read", "write", "decide"] satisfies Grant["verbs"];

/** Refuses what can't be a grant. botcore would too, but its refusal would blame the browser. */
function check({ scope, verbs: may }: Grant): void {
  if (!Array.isArray(scope) || scope.length === 0) throw new Error("it has no scope that is a list of tiers");
  if (scope.includes("")) throw new Error("it has an empty tier");
  if (!Array.isArray(may) || may.length === 0) throw new Error("it has no list of verbs");
  const unknown = may.find((verb) => !verbs.includes(verb));
  if (unknown !== undefined) throw new Error(`${JSON.stringify(unknown)} is not a verb`);
}

function json(body: string, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(body, { status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...headers } });
}

function unescape(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch {
    throw invalid(`${part} is not percent-encoded text`);
  }
}

/**
 * Reads the parameters. One that can't be read is refused, and not left out or guessed: without
 * its selector a stream would cover more.
 */
function parameters({ search }: URL): URLSearchParams {
  const text = (part: string) => {
    try {
      return decodeURIComponent(part.replaceAll("+", " "));
    } catch {
      throw invalid("the query is not percent-encoded text");
    }
  };
  // Some read a semicolon as the end of a parameter, and others don't.
  if (search.includes(";")) throw invalid("the query has a semicolon that is not percent-encoded");
  const pairs = search.slice(1).split("&").filter(Boolean).map((pair): [string, string] => {
    const [, name = "", value = ""] = /^([^=]*)=?(.*)$/s.exec(pair)!;
    return [text(name), text(value)];
  });
  return new URLSearchParams(pairs);
}

function start(value: string | null): "now" | "beginning" {
  if (value === null || value === "" || value === "now") return "now";
  if (value === "beginning") return value;
  throw invalid("start is now or beginning");
}

function selector(query: URLSearchParams, grant: Grant): Selector {
  const parts: Selector[] = [
    ...query.getAll("thread").map((thread) => ({ thread })),
    ...query.getAll("tree").map((tree) => ({ tree })),
    ...query.getAll("under").map((path) => ({ under: path.split("/").map(unescape) })),
  ];
  if (parts.length === 0) return { under: grant.scope };
  return parts.length === 1 ? parts[0]! : { anyOf: parts };
}

async function page(client: Client, thread: string, { signal }: Request, url: URL): Promise<Response> {
  const query = parameters(url);
  const number = (name: string) => {
    const value = query.get(name) || "0";
    if (!/^\d+$/.test(value)) throw invalid(`${name} is a whole number`);
    return Number(value);
  };
  const { events, lastSeq } = await client.events(thread, { after: number("after"), limit: number("limit"), signal });
  return json(`{"events":[${events.map(eventJSON).join(",")}],"last_seq":${lastSeq}}`);
}

async function submit(client: Client, thread: string, request: Request): Promise<Response> {
  const body = await read(request);
  const text = string(body, "text");
  if (!text) throw invalid("text is missing or empty");
  const mode = string(body, "mode") || "queue";
  if (mode !== "queue" && mode !== "steer") throw invalid("mode is queue or steer");
  const { turn, created, steered } = await client.submit(thread, { text, key: string(body, "key"), mode }, request);
  return json(encodeJSON({ turn, created, steered }));
}

async function answer(client: Client, thread: string, request: Request): Promise<Response> {
  const body = await read(request);
  if (body.answer === undefined) throw invalid("answer is missing");
  const accepted = await client.answer(thread, string(body, "turn"), string(body, "key"), body.answer, request);
  return json(encodeJSON({ accepted }));
}

async function cancelThread(client: Client, thread: string, request: Request): Promise<Response> {
  const { tree = false } = await read(request);
  if (typeof tree !== "boolean") throw invalid("tree is true or false");
  await (tree ? client.cancelTree(thread, request) : client.cancelThread(thread, request));
  return json("{}");
}

async function cancelTurn(client: Client, turn: string, request: Request): Promise<Response> {
  await read(request);
  await client.cancelTurn(turn, request);
  return json("{}");
}

function string(body: Record<string, unknown>, name: string): string {
  const value = body[name] ?? "";
  if (typeof value !== "string") throw invalid(`${name} is not a string`);
  return value;
}

/** Every escape in a JSON text that counts here: a whole surrogate pair, half of one, or another. Only half of one has 6 characters. */
const escapes = /\\u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}|\\u[dD][89a-fA-F][0-9a-fA-F]{2}|\\./g;

/** Reads the body of a request, which has to be a JSON object. */
async function read(request: Request): Promise<Record<string, unknown>> {
  // A form or a script of another site can send other types with the user's cookie, but not this one.
  const type = request.headers.get("Content-Type")?.split(";")[0]!.trim().toLowerCase();
  if (type !== "application/json") throw invalid("the body has to be declared as application/json", 415);
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.length;
    if (size > maxBody) throw invalid("the body is too large", 413);
    chunks.push(chunk);
  }
  let text: string;
  let body: unknown;
  try {
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(Buffer.concat(chunks));
  } catch {
    throw invalid("the body is not UTF-8");
  }
  try {
    body = decodeExactJSON(text);
  } catch {
    throw invalid("the body is not JSON");
  }
  // Nothing is put in its place, or the runtime would get what nobody has said.
  if (text.match(escapes)?.some((e) => e.length === 6)) throw invalid("the body has half of a surrogate pair, which is not Unicode");
  if (typeof body !== "object" || body === null || Array.isArray(body)) throw invalid("the body is not a JSON object");
  return body as Record<string, unknown>;
}
