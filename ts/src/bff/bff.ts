import type { Client, Grant, Selector } from "../client/index.js";
import { BotcoreError, decodeExactJSON, defaultLogger, encodeJSON, onAbort } from "../core/index.js";
import type { ErrorCode, Logger } from "../core/index.js";
import { active, activeOr, within } from "../wire/telemetry.js";
import { eventJSON, retryAfter } from "./format.js";
import type { Problem } from "./format.js";
import { OpenStreams, watch } from "./login.js";
import type { Login, OpenStream } from "./login.js";
import { allowed, fromElsewhere } from "./origin.js";
import { eventStream } from "./stream.js";

const maxBody = 1 << 20;
/** The largest number that every language has exactly. */
const maxAfter = Number.MAX_SAFE_INTEGER;
const maxLimit = 2 ** 31 - 1;

/** What a BFF needs from its app. C is what the app gives along with a request, if anything. */
export interface Config<C = undefined> {
  /**
   * Makes the calls to botcore. Give it a service token whose grant is the most that any user of
   * the app may do, because botcore holds every grant from `login` to that.
   */
  client: Client;
  /**
   * Turns the app's own login into a grant: what the user who sent the request may do. Without
   * one, the request is refused. It never gets to see a grant that the browser asks for, because
   * browsers can't. `context` is what `handle` got. With a `key` next to the grant, the app can
   * close the login's streams, see {@link Bff.closeStreams}.
   *
   * If it throws a {@link BotcoreError}, the browser gets its code and message, for example of
   * `new BotcoreError("denied", "your trial is over")`. So don't let the error of a call to botcore
   * through as it is: its message is for the app's developers. Of any other error, also one that a
   * BotcoreError caused, it only learns that there was one. The same goes for a grant that can't
   * be one: without a scope or verbs, or with an empty tier or an unknown verb.
   *
   * It is called for each request, and for an open stream of events again every `loginRecheck`. It
   * then gets a copy of the request that opened the stream, with the headers as they were, and the
   * same `context`: it sees that a session was ended in the app's store, and not that the browser
   * has other cookies now. So it has to look the login up itself, and not take what middleware has
   * read for the request. The signal of the copy ends after 10 seconds, or after `loginRecheck` if
   * that is shorter.
   */
  login(request: Request, context: C): Login | null | undefined | Promise<Login | null | undefined>;
  /**
   * How often the login of an open stream is asked for again, in milliseconds. A stream whose login
   * is gone or has another grant or key then ends. So it does after three checks in a row that
   * failed. The default, also for 0, is 30 seconds. Below 0 nothing is asked before the stream is
   * `maxStreamAge` old.
   */
  loginRecheck?: number | undefined;
  /**
   * How many streams of events one login can have open at a time in this process. One more is
   * refused with the status 429. The default is 100, which is a lot of tabs, and below 0 there is no
   * limit. It counts by the `key` from `login`. Without a key, logins can't be told apart, and
   * nothing is limited.
   */
  maxStreamsPerLogin?: number | undefined;
  /** The prefix of the paths, such as "/botcore". It is empty by default. */
  path?: string | undefined;
  /**
   * Other origins whose pages may post here, such as "https://app.example.com". The origin that the
   * BFF is served on needs no entry. Any other is refused, a subdomain of the same site included.
   * The BFF itself sends no CORS headers, so for those listed here the app has to.
   *
   * Without TLS, and in old browsers, a page's own origin is told by the header Host. If a proxy
   * changes that, list the origin here.
   */
  allowedOrigins?: readonly string[] | undefined;
  /**
   * How long a stream of events lasts, in milliseconds, before the browser has to come back and
   * the login is asked again. Nothing is lost then. The default is 10 minutes.
   */
  maxStreamAge?: number | undefined;
  /** How long a stream may be quiet before it gets a heartbeat, in milliseconds. The default is 15 seconds. */
  heartbeat?: number | undefined;
  logger?: Logger | undefined;
  /**
   * Has the calls to botcore, and so the turns, go on in the trace that a browser names in the header
   * "traceparent". Without it the header is ignored: whoever can log in could otherwise put spans
   * into any trace of yours whose id they know, and decide which of them are kept and paid for. Set
   * it if all users are your own, or if what is in front of the BFF replaces the header.
   * "tracestate" is never taken from a browser.
   *
   * A span that is active when `handle` is called counts either way, before the header.
   * Instrumentation of the HTTP server often makes one, and often trusts the header by itself. Either
   * takes a context manager, which the SDK of OpenTelemetry for Node sets.
   */
  trustTraceparent?: boolean | undefined;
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

/**
 * What a browser is told of botcore's error. botcore's own message is for the app's developers: it
 * can name the grant of the service token, which no browser may learn.
 */
const messages: Partial<Record<ErrorCode, string>> = {
  invalid: "botcore can't take this request",
  denied: "this login may not do that",
  not_found: "there is no such thing, or this login may not see it",
  busy: "too much is waiting; try again later",
  limit_exceeded: "a limit is reached",
  has_children: "the thread has children",
  internal: "internal error",
  unavailable: "the service is not available right now; try again later",
};

const statuses: Partial<Record<ErrorCode, number>> = { invalid: 400, denied: 403, not_found: 404, busy: 429, internal: 500, unavailable: 503 };

type Call = (client: Client, id: string, request: Request, search: string) => Promise<Response>;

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
  readonly #origins: ReadonlySet<string>;
  readonly #streams: OpenStreams;

  constructor(config: Config<C>) {
    this.#config = config;
    this.#path = (config.path ?? "").replace(/\/+$/, "");
    this.#log = config.logger ?? defaultLogger;
    this.#streams = new OpenStreams(config.maxStreamsPerLogin || 100);
    this.#origins = allowed(config.allowedOrigins);
  }

  /**
   * Returns a client that may do what the user who sent the request may, or undefined if there is
   * no login. The BFF for Go has the error `core.ErrDenied` then. It is for the app's own
   * endpoints, for example to create a thread.
   */
  async client(request: Request, ...[context]: C extends undefined ? [context?: C] : [context: C]): Promise<Client | undefined> {
    return (await this.#login(request, context as C))?.client;
  }

  /**
   * Closes the open streams of a login at once: those for which `login` returned this `key`. An app
   * calls it on logout, after it has ended the login on its side. Each browser then comes back once,
   * and `login` decides: without a login it gets a 401 and stops. So the key can also be a user's
   * whose other logins go on, and the call also serves to have a new grant take effect at once. It
   * doesn't wait for the browsers. An empty key closes nothing.
   *
   * It reaches the streams of this Bff and not those of other processes. There, `loginRecheck` ends
   * them. To be faster, an app with several processes tells them all over its own pub/sub, and each
   * calls `closeStreams`.
   */
  closeStreams(key: string): void {
    this.#streams.close(key);
  }

  async #login(request: Request, context: C): Promise<{ client: Client; grant: Login } | undefined> {
    const login = await this.#config.login(request, context);
    if (!login) return undefined;
    try {
      check(login);
      // The app may go on using what it returned.
      const grant = { scope: [...login.scope], verbs: [...login.verbs], key: login.key };
      return { client: this.#config.client.withGrant(grant), grant };
    } catch (err) {
      // The app is wrong here, and not the browser.
      throw new Error("bff: login returned something that is no grant", { cause: err });
    }
  }

  /**
   * Answers a request. It never throws.
   *
   * A path with a segment "." or "..", also written as "%2e", is a 404. But `new Request()` resolves
   * such segments, also the encoded ones, and takes a backslash for a slash, and nobody can tell
   * afterwards. A Request also says nothing of a connection. {@link nodeHandler} takes care of both.
   * With another server, it is up to that server to refuse such paths before it makes a Request,
   * and to close the connection of a browser that takes nothing.
   */
  async handle(request: Request, ...[context]: C extends undefined ? [context?: C] : [context: C]): Promise<Response> {
    try {
      return await within(this.#traced(request), () => this.#route(request, context as C));
    } catch (err) {
      const { status, problem, headers } = this.#refusal(err, request);
      return json(`{"error":${encodeJSON({ code: problem.code, message: problem.message })}}`, status, headers);
    }
  }

  /** The active context, with the span that the request's header names if that counts. */
  #traced(request: Request) {
    return this.#config.trustTraceparent ? activeOr(request.headers.get("traceparent") ?? "") : active();
  }

  async #route(request: Request, context: C): Promise<Response> {
    // Not read with a URL, which would resolve segments like "..".
    const [, whole = "", search = ""] = /^[^:/?#]+:\/\/[^/?#]*([^?#]*)(\?[^#]*)?/.exec(request.url) ?? [];
    const path = whole.startsWith(`${this.#path}/`) ? whole.slice(this.#path.length) : "";
    // First of all, because Go's net/http does this before any handler is asked.
    if (/%(?![0-9a-f]{2})/i.test(whole)) throw invalid("the path is not percent-encoded text");
    const found = path.split("/").some(dots) ? undefined : routes.find(([, pattern]) => pattern.test(path));
    if (!found) throw new Refusal(404, { code: "not_found", message: "there is no such path" });
    const [method, pattern, call] = found;
    if (request.method !== method) {
      throw new Refusal(405, { code: "not_found", message: `this path takes ${method}` }, { Allow: method });
    }
    if (method === "POST" && fromElsewhere(request, this.#origins)) {
      throw new Refusal(403, { code: "denied", message: "the request comes from another site" });
    }
    if (call !== "events") {
      const { client } = await this.#admit(request, context);
      return call(client, unescape(pattern.exec(path)![1]!), request, search);
    }
    // It is there before the login, so that no call of closeStreams is missed.
    const stream = this.#streams.open();
    try {
      return await this.#stream(request, context, search, stream);
    } catch (err) {
      this.#streams.forget(stream);
      throw err;
    }
  }

  /** The login of a request, or what the browser is told without one. */
  async #admit(request: Request, context: C): Promise<{ client: Client; grant: Login }> {
    let login;
    try {
      login = await this.#login(request, context);
    } catch (err) {
      if (request.signal.aborted) throw err; // the browser has gone, and #refusal knows what to do with that
      // Such an error is meant for the browser. Its fix is for developers.
      if (err instanceof BotcoreError && err.code !== "internal") {
        throw new Refusal(statuses[err.code] ?? 409, { code: err.code, message: err.detail || err.code });
      }
      throw new Error("bff: the login failed", { cause: err }); // also if it could not reach botcore
    }
    if (!login) throw new Refusal(401, { code: "denied", message: "there is no login" });
    return login;
  }

  async #stream(request: Request, context: C, search: string, stream: OpenStream): Promise<Response> {
    const { client, grant } = await this.#admit(request, context);
    if (!this.#streams.name(stream, grant.key)) {
      throw new Refusal(429, { code: "busy", message: "this login has too many open streams" });
    }
    const query = parameters(search);
    return eventStream(client, selector(query, grant), stream, {
      cursor: request.headers.get("Last-Event-ID") || query.get("cursor") || "",
      start: start(query.get("start")),
      signal: request.signal,
      maxAge: positive(this.#config.maxStreamAge, 10 * 60_000),
      heartbeat: positive(this.#config.heartbeat, 15_000),
      refusal: (err) => this.#refusal(err, request),
      opened: (signal) => {
        onAbort(signal, () => this.#streams.forget(stream));
        void watch(stream, signal, {
          ask: async (signal) => (await this.#login(new Request(request, { signal }), context))?.grant,
          was: grant,
          whole: !["thread", "tree", "under"].some((name) => query.has(name)),
          every: this.#config.loginRecheck || 30_000,
          log: this.#log,
        });
      },
    });
  }

  /** Says what a browser is told about an error, and logs what it isn't told. */
  #refusal(err: unknown, request: Request): Refusal {
    if (err instanceof Refusal) return err;
    // Nobody reads this, but the app may count or log the status.
    if (request.signal.aborted) return new Refusal(503, { code: "unavailable", message: "the request was given up" });
    let code: ErrorCode = "internal";
    if (err instanceof BotcoreError) code = err.code;
    else if (err instanceof Error && err.name === "TransportError") code = "unavailable";
    if (code === "internal" || code === "unavailable") this.#log.error("a request of a browser failed", { error: err });
    else this.#log.info("botcore refused a request of a browser", { error: err });
    return new Refusal(statuses[code] ?? 409, { code, message: messages[code] ?? "this can't be done now" });
  }
}

const verbs: readonly unknown[] = ["read", "write", "decide"] satisfies Grant["verbs"];

/** A setting, or its default for 0 and below, as in the BFF for Go. */
const positive = (set: number | undefined, normal: number) => (set && set > 0 ? set : normal);

/** Refuses what can't be a grant. botcore would too, but its refusal would blame the browser. */
function check({ scope, verbs: may }: Grant): void {
  if (!Array.isArray(scope) || scope.length === 0) throw new Error("it has no scope that is a list of tiers");
  if (scope.includes("")) throw new Error("it has an empty tier");
  if (!Array.isArray(may) || may.length === 0) throw new Error("it has no list of verbs");
  const unknown = may.find((verb) => !verbs.includes(verb));
  if (unknown !== undefined) throw new Error(`${JSON.stringify(unknown)} is not a verb`);
}

/**
 * Reports whether a segment of a path, still encoded, is "." or "..". Some servers and proxies
 * resolve those and others don't, so no path has any.
 */
const dots = (segment: string) => /^(?:\.|%2e){1,2}$/i.test(segment);

function json(body: string, status = 200, headers: Record<string, string> = {}): Response {
  const seconds = retryAfter(status);
  const later: Record<string, string> = seconds ? { "Retry-After": String(seconds) } : {};
  return new Response(body, {
    status,
    headers: { "Content-Type": "application/json", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", ...later, ...headers },
  });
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
function parameters(search: string): URLSearchParams {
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

async function page(client: Client, thread: string, { signal }: Request, search: string): Promise<Response> {
  const query = parameters(search);
  const number = (name: string, most: number) => {
    const value = query.get(name) || "0";
    if (!/^\d+$/.test(value) || Number(value) > most) throw invalid(`${name} is not a whole number from 0 to ${most}`);
    return Number(value);
  };
  const { events, lastSeq } = await client.events(thread, { after: number("after", maxAfter), limit: number("limit", maxLimit), signal });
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
  const { accepted, refusal } = await client.answer(thread, string(body, "turn"), string(body, "key"), body.answer, request);
  return json(encodeJSON(refusal ? { accepted, refusal } : { accepted }));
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

/**
 * Reads a field that is a string, or empty if it is missing. One that is null is refused: a submit
 * whose key got lost on the way would be stored again with each repeat.
 */
function string(body: Record<string, unknown>, name: string): string {
  const { [name]: value = "" } = body;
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
  try {
    for await (const chunk of request.body ?? []) {
      size += chunk.length;
      if (size > maxBody) break;
      chunks.push(chunk);
    }
  } catch {
    throw invalid("the body can't be read");
  }
  if (size > maxBody) throw invalid("the body is too large", 413);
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
