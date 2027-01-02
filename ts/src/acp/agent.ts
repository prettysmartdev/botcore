// This is the only file of the package that knows the protocol library. It turns what the agent
// sends into items, and the rest of the package works with those. A new version of the protocol
// should change nothing else.
//
// The library's "unstable" entry has the parts of ACP that aren't final yet, such as the tokens
// a prompt used. They are only read, and nothing of them is offered to the agent.

import * as acp from "@agentclientprotocol/sdk/unstable";
import type { Readable } from "node:stream";

import { decodeExactJSON, duration, encodeJSON, errorText, toError } from "../core/index.js";
import type { Logger } from "../core/index.js";
import type { Place } from "./config.js";
import { eventTypes, extensionPrefix } from "./events.js";
import type { Plan, SessionInfo, Stop, ToolCall, Usage } from "./events.js";
import { Arrivals } from "./arrivals.js";
import type { Item } from "./arrivals.js";
import { cleanJSON, cleanJSONText, cleanText, encodeACP, firstBytes, isObject, members } from "./json.js";
import { AgentProcess } from "./process.js";

// Cuts the details an agent adds to an error, in bytes.
const maxErrorData = 500;
// The longest message an agent may send, in bytes.
const maxMessage = 10 << 20;
// How long session/set_mode waits for its answer before it is sent a second time, in ms.
const modeAgain = 5_000;
const authRequired = -32000;
const methodNotFound = -32601;

/** What is needed to start an agent. */
export interface LaunchOptions {
  command: string[];
  env: NodeJS.ProcessEnv;
  authMethod: string;
  mode: string;
  startTimeout: number;
}

/**
 * The error of a session that was opened again and then couldn't be set to the mode of the
 * Config. The session is still the thread's.
 */
export class ModeError extends Error {}

/**
 * A running agent process and the ACP connection to it. It has at most one session, and one
 * prompt at a time.
 */
export class Agent {
  readonly process: AgentProcess;
  readonly #conn: acp.ClientConnection;
  readonly #log: Logger;
  readonly #mode: string; // Config.mode
  #hello: Partial<acp.InitializeResponse> = {};
  #session = "";
  #arrivals: Arrivals | undefined; // where updates go, if there is a prompt
  #replayed = 0; // pieces of conversation seen while loading

  private constructor(process: AgentProcess, mode: string, log: Logger) {
    this.process = process;
    this.#mode = mode;
    this.#log = log;
    this.#conn = acp
      .client({ name: "botcore" })
      .onNotification("session/update", ({ params }) => this.#updated(params))
      .onRequest("session/request_permission", ({ params, signal }) => this.#requestPermission(params, signal))
      // The rest of what an agent can ask for wasn't offered to it.
      .onRequest("*", ({ method }) => {
        throw new acp.RequestError(methodNotFound, "Method not found", { method });
      })
      .connect({
        readable: ReadableStream.from(messages(process.stdout, log)),
        writable: new WritableStream({ write: (message) => process.write(`${JSON.stringify(message)}\n`) }),
      });
  }

  /** Starts the agent and agrees on the protocol with it. The signal bounds only the start. */
  static async launch(signal: AbortSignal, options: LaunchOptions, place: Place, log: Logger): Promise<Agent> {
    const env = { ...options.env, ...place.env };
    let started: AgentProcess;
    try {
      started = await AgentProcess.start(options.command, env, place.dir, log);
    } catch (err) {
      throw new Error(`starting the agent: ${startError(options.command[0]!, toError(err))}`, { cause: err });
    }
    const agent = new Agent(started, options.mode, log);
    try {
      await agent.#greet(signal, options);
    } catch (err) {
      await agent.close();
      throw err;
    }
    return agent;
  }

  async #greet(signal: AbortSignal, { authMethod, startTimeout }: LaunchOptions): Promise<void> {
    this.#hello = await this.#call(signal, startTimeout, "initialize", {
      protocolVersion: acp.PROTOCOL_VERSION,
      clientInfo: { name: "botcore", version: "1" },
      // No file system and no terminal: the agent has its own.
      clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
    });
    const version = this.#hello.protocolVersion ?? 0;
    if (version !== acp.PROTOCOL_VERSION) {
      throw new Error(`the agent speaks version ${version} of ACP, and this runtime only version ${acp.PROTOCOL_VERSION}`);
    }
    if (authMethod) await this.#call(signal, startTimeout, "authenticate", { methodId: authMethod });
  }

  /** What the agent calls itself. */
  get info(): Pick<SessionInfo, "agent" | "version"> {
    const { name, version } = this.#hello.agentInfo ?? {};
    return { ...(name && { agent: cleanText(name) }), ...(version && { version: cleanText(version) }) };
  }

  /** Reports whether the agent offers a way to reopen a session. */
  can(path: "resume" | "load"): boolean {
    const offered = this.#hello.agentCapabilities;
    return path === "load" ? offered?.loadSession === true : Boolean(offered?.sessionCapabilities?.resume);
  }

  /** Whether the connection is gone. It doesn't come back. */
  get dead(): boolean {
    return this.#conn.signal.aborted || this.process.ended || this.process.broken;
  }

  close(): Promise<void> {
    return this.process.close();
  }

  /**
   * Makes a set-up request with a time limit. An agent that doesn't answer in time is killed,
   * because nobody knows what state it is in.
   */
  async #call<M extends acp.AgentRequestMethod>(
    signal: AbortSignal,
    limit: number,
    method: M,
    params: acp.AgentRequestParamsByMethod[M],
  ): Promise<acp.AgentRequestResponsesByMethod[M]> {
    const cut = new AbortController();
    const cutShort = () => cut.abort(signal.reason);
    const late = () => cut.abort(new Error(`${method}: the agent did not answer within ${duration(limit)}`));
    const timer = setTimeout(late, limit);
    const stopped = new Promise<never>((_, reject) => {
      cut.signal.addEventListener("abort", () => {
        this.process.kill();
        reject(cut.signal.reason);
      });
    });
    signal.addEventListener("abort", cutShort);
    if (signal.aborted) cutShort();
    try {
      return ((await Promise.race([this.#conn.agent.request(method, params), stopped])) ?? {}) as acp.AgentRequestResponsesByMethod[M];
    } catch (err) {
      if (cut.signal.aborted) throw cut.signal.reason;
      throw new Error(`${method}: ${await this.#explain(err)}`, { cause: err });
    } finally {
      clearTimeout(timer);
      signal.removeEventListener("abort", cutShort);
    }
  }

  /** Starts an empty session and returns its id. */
  async newSession(signal: AbortSignal, limit: number, cwd: string): Promise<string> {
    const { sessionId, modes } = await this.#call(signal, limit, "session/new", { cwd, mcpServers: [] });
    if (!sessionId) throw new Error("session/new: the agent gave no session id");
    this.#session = sessionId;
    await this.#setMode(signal, limit, modes);
    return sessionId;
  }

  /**
   * Puts the session that was just opened into the mode of the Config, if it names one. opened is
   * what the agent said about its modes, if it said it.
   */
  async #setMode(signal: AbortSignal, limit: number, opened: acp.SessionModeState | null | undefined): Promise<void> {
    const mode = this.#mode;
    if (!mode) return;
    if (opened) {
      if (opened.currentModeId === mode) return;
      const offered = (opened.availableModes ?? []).map((m) => cleanText(m.id));
      if (!offered.includes(mode)) {
        throw new Error(
          `session/set_mode: the agent doesn't offer the mode ${JSON.stringify(mode)} for this session. It has: ${offered.join(", ")}`,
        );
      }
    }
    const request = { sessionId: this.#session, modeId: mode };
    // An agent can leave this request without an answer when it comes right after the opening, and
    // answer the same one a moment later. So it is asked once more before the time is up, which
    // kills it.
    const wait = Math.min(limit, modeAgain);
    const first = new AbortController();
    const giveUp = () => first.abort();
    const timer = setTimeout(giveUp, wait);
    signal.addEventListener("abort", giveUp);
    if (signal.aborted) giveUp();
    try {
      await this.#conn.agent.request("session/set_mode", request, { cancellationSignal: first.signal, stopWaitingOnCancel: true });
      return;
    } catch (err) {
      if (!first.signal.aborted) throw new Error(`session/set_mode: ${await this.#explain(err)}`, { cause: err });
    } finally {
      clearTimeout(timer);
      signal.removeEventListener("abort", giveUp);
    }
    signal.throwIfAborted();
    this.#log.info("the agent didn't answer session/set_mode, asking again", { session: this.#session, after: duration(wait) });
    await this.#call(signal, limit, "session/set_mode", request);
  }

  /**
   * Resumes or loads a session. It returns how many pieces of conversation the agent sent while
   * it loaded. It throws a {@link ModeError} if only the mode couldn't be set.
   */
  async reopen(signal: AbortSignal, limit: number, path: "resume" | "load", sessionId: string, cwd: string): Promise<number> {
    this.#session = sessionId;
    this.#replayed = 0;
    const { modes } = await this.#call(signal, limit, `session/${path}`, { sessionId, cwd, mcpServers: [] });
    try {
      await this.#setMode(signal, limit, modes);
    } catch (err) {
      throw new ModeError(errorText(toError(err)), { cause: err });
    }
    return this.#replayed;
  }

  /**
   * Sends one prompt and returns at once. Everything the agent sends is put in the arrivals, and
   * the prompt's answer comes last. That one always comes, at the latest when the process has
   * ended.
   */
  prompt(blocks: string[]): Arrivals {
    const arrivals = new Arrivals();
    this.#arrivals = arrivals;
    const prompt = blocks.map((text) => ({ type: "text" as const, text }));
    void this.#conn.agent
      .request("session/prompt", { sessionId: this.#session, prompt })
      .then(toStop)
      .then(
        (stop) => ({ stop }),
        async (err: unknown) => {
          const error = new Error(await this.#explain(err), { cause: err });
          return { stop: { error: error.message }, error };
        },
      )
      .then((done) => {
        this.#arrivals = undefined;
        arrivals.push({ kind: "done", ...done });
      });
    return arrivals;
  }

  /** Asks the agent to stop its prompt. The prompt still has to end. */
  cancel(): void {
    this.#conn.agent
      .notify("session/cancel", { sessionId: this.#session })
      .catch((err: unknown) => this.#log.debug("sending the cancel failed", { error: err }));
  }

  /**
   * Turns an error of the library into a text for the reader of the log. The id of the session is
   * taken out of what the agent says, because it is a ref and subscribers read the log.
   */
  async #explain(err: unknown): Promise<string> {
    if (this.dead) return `the agent process ended (${await this.process.state()})`;
    if (!(err instanceof acp.RequestError)) return errorText(toError(err));
    const hide = (said: string) => (this.#session ? said.replaceAll(this.#session, "<session>") : said);
    let text = hide(cleanText(err.message));
    if (err.code === authRequired) text = `the agent needs a login or a key: ${text}`;
    const data = err.data === undefined ? "" : hide(cleanJSONText(typeof err.data === "string" ? err.data : encodeJSON(err.data)));
    if (data && data !== "{}") {
      const cut = firstBytes(data, maxErrorData);
      text += ` ${cut}${cut.length < data.length ? "..." : ""}`;
    }
    return `${text} (code ${err.code})`;
  }

  #updated({ sessionId, update }: acp.SessionNotification): void {
    if (sessionId !== this.#session) {
      this.#log.debug("ignored an update for another session", { session: sessionId });
    } else if (this.#arrivals) {
      const item = translate(update);
      if (item) this.#arrivals.push(item);
    } else if (update.sessionUpdate === "user_message_chunk" || update.sessionUpdate === "agent_message_chunk") {
      this.#replayed++;
    }
  }

  async #requestPermission(p: acp.RequestPermissionRequest, signal: AbortSignal): Promise<acp.RequestPermissionResponse> {
    const cancelled = { outcome: { outcome: "cancelled" as const } };
    const arrivals = this.#arrivals;
    if (!arrivals || p.sessionId !== this.#session) return cancelled;
    const options = p.options.map((o) => ({ id: cleanText(o.optionId), name: cleanText(o.name), kind: o.kind }));
    const question = { kind: "permission" as const, tool_call: toolCall(p.toolCall), options };
    const option = await new Promise<string>((reply) => {
      signal.addEventListener("abort", () => reply(""));
      if (signal.aborted) reply("");
      arrivals.push({ kind: "permission", permission: { question, signal, reply } });
    });
    // The agent gets the id as it wrote it.
    const chosen = option && p.options.find((o) => cleanText(o.optionId) === option);
    return chosen ? { outcome: { outcome: "selected", optionId: chosen.optionId } } : cancelled;
  }
}

/**
 * Words the common reasons why a program can't be started the same in every SDK, because a turn that
 * fails with one stores it.
 */
function startError(program: string, err: Error): string {
  switch ((err as NodeJS.ErrnoException).code) {
    case "ENOENT":
      return `${program}: there is no such program, or no such directory`;
    case "EACCES":
    case "EPERM":
      return `${program}: it may not be run`;
  }
  return errorText(err);
}

/** Reads the messages of an agent, one a line, until its output ends. */
async function* messages(stdout: Readable, log: Logger): AsyncGenerator<acp.AnyMessage, void, undefined> {
  let parts: Buffer[] = []; // of a line that isn't complete
  let size = 0;
  const take = (end: Buffer): acp.AnyMessage[] => {
    const line = Buffer.concat([...parts, end]).toString("utf8").trim();
    parts = [];
    size = 0;
    if (!line) return [];
    try {
      return [decodeMessage(line)];
    } catch (err) {
      // Some agents, or what starts them, print more than the protocol.
      log.warn("the agent wrote a line that is no message", { line: firstBytes(line, 200), error: err });
      return [];
    }
  };
  try {
    for await (let chunk of stdout as AsyncIterable<Buffer>) {
      for (let end; (end = chunk.indexOf(10)) >= 0; chunk = chunk.subarray(end + 1)) yield* take(chunk.subarray(0, end));
      parts.push(chunk);
      size += chunk.length;
      if (size > maxMessage) throw new Error(`the agent sent a message of more than ${maxMessage} bytes`);
    }
  } catch (err) {
    // When the process has ended, the rest of its output may be cut off. That is an end like any.
    if ((err as NodeJS.ErrnoException).code !== "ERR_STREAM_PREMATURE_CLOSE") {
      log.error("reading from the agent failed", { error: err });
      throw err;
    }
  }
  yield* take(Buffer.alloc(0));
}

/**
 * Decodes a message. JSON that is only passed on keeps its numbers as the agent wrote them, and
 * an error's data becomes the text it is.
 */
export function decodeMessage(line: string): acp.AnyMessage {
  const message: unknown = JSON.parse(line);
  if (!isObject(message)) throw new Error("it is not a JSON object");
  if (/"(rawInput|rawOutput|_meta)"/.test(line)) keepExact(message, decodeExactJSON(line) as Record<string, unknown>);
  if (isObject(message.error) && message.error.data !== undefined) {
    message.error.data = members(members(line).error!).data;
  }
  if (isObject(message.params)) {
    // The library drops a kind it doesn't know, and ACP says that it means "other".
    if (isObject(message.params.update)) fillIn(message.params.update);
    const call = message.params.update ?? message.params.toolCall;
    if (isObject(call) && call.kind && call.toolCallId !== undefined && !toolKinds.has(call.kind as string)) call.kind = "other";
  }
  return { ...message, jsonrpc: "2.0" } as acp.AnyMessage;
}

// What the protocol requires of an update, and an agent may forget. The library would drop the update,
// and with it a tool call that did happen.
const required: Record<string, Record<string, unknown>> = {
  tool_call: { toolCallId: "", title: "" },
  tool_call_update: { toolCallId: "" },
  plan: { entries: [] },
  usage_update: { used: 0, size: 0 },
  current_mode_update: { currentModeId: "" },
  available_commands_update: { availableCommands: [] },
  config_option_update: { configOptions: [] },
};

/** Makes what is missing in an update empty, as the Go SDK's library reads it. */
function fillIn(update: Record<string, unknown>): void {
  const kind = String(update.sessionUpdate);
  for (const [k, empty] of Object.entries(Object.hasOwn(required, kind) ? required[kind]! : {})) update[k] ??= empty;
  if (isObject(update.content) && update.content.type === "text") update.content.text ??= "";
}

function keepExact(value: Record<string, unknown> | unknown[], exact: Record<string, unknown> | unknown[]): void {
  const to = value as Record<string, unknown>;
  const from = exact as Record<string, unknown>;
  for (const [k, v] of Object.entries(to)) {
    if (k === "rawInput" || k === "rawOutput" || k === "_meta") to[k] = from[k];
    else if (typeof v === "object" && v !== null) keepExact(v as Record<string, unknown>, from[k] as Record<string, unknown>);
  }
}

const toolKinds = new Set<string>(
  ["read", "edit", "delete", "move", "search", "execute", "think", "fetch", "switch_mode", "other"] satisfies acp.ToolKind[],
);

/** Reads the answer to a prompt. The library doesn't check it. */
function toStop(answer: unknown): Stop {
  if (!isObject(answer)) return {};
  const { stopReason, usage } = answer;
  const tokens = isObject(usage) ? toTokens(usage) : undefined;
  return {
    ...(typeof stopReason === "string" && stopReason && { reason: cleanText(stopReason) }),
    ...(tokens !== undefined && { usage: tokens }),
  };
}

function toTokens(usage: Record<string, unknown>): unknown {
  const required = ["inputTokens", "outputTokens", "totalTokens"];
  const optional = ["cachedReadTokens", "cachedWriteTokens", "thoughtTokens"];
  if (!required.every((k) => Number.isInteger(usage[k]))) return undefined;
  const known = [...required, ...optional.filter((k) => Number.isInteger(usage[k]))];
  return encodeACP(Object.fromEntries([...known, "_meta"].map((k) => [k, usage[k]])));
}

/** Turns an update into an item, or returns undefined for one that says nothing new. */
export function translate(update: acp.SessionUpdate): Item | undefined {
  const event = (type: string, id: string, data: unknown): Item => ({ kind: "event", type, id, data });
  switch (update.sessionUpdate) {
    case "user_message_chunk":
      return undefined; // the turn's own input, which is in the log
    case "agent_message_chunk":
      if (update.content.type !== "text") break;
      return { kind: "text", id: cleanText(update.messageId ?? ""), text: cleanText(update.content.text) };
    case "agent_thought_chunk":
      if (update.content.type !== "text") break;
      return event(eventTypes.thinking, cleanText(update.messageId ?? ""), { text: cleanText(update.content.text) });
    case "tool_call": {
      const { content, locations, ...rest } = update;
      const call = toolCall({ ...rest, ...(content?.length && { content }), ...(locations?.length && { locations }) });
      return event(eventTypes.toolCall, call.id, call);
    }
    case "tool_call_update": {
      const call = toolCall(update);
      return event(eventTypes.toolCall, call.id, call);
    }
    case "plan": {
      const entries = update.entries.map((e) => ({ content: cleanText(e.content), priority: e.priority, status: e.status }));
      return event(eventTypes.plan, "", { entries } satisfies Plan);
    }
    case "usage_update": {
      const cost = encodeACP(update.cost ?? null);
      return event(eventTypes.usage, "", { used: update.used, size: update.size, ...(cost !== undefined && { cost }) } satisfies Usage);
    }
    case "current_mode_update":
      return event(eventTypes.mode, "", { id: cleanText(update.currentModeId) });
    case "session_info_update": {
      // Here null says that a value was cleared.
      const cleared = Object.fromEntries(Object.entries(update).filter(([, v]) => v === null));
      return event(extensionPrefix + update.sessionUpdate, "", { ...(encodeACP(update) as object), ...cleared });
    }
  }
  return event(extensionPrefix + update.sessionUpdate, "", encodeACP(update));
}

function toolCall(t: acp.ToolCallUpdate): ToolCall {
  const call: ToolCall = { id: cleanText(t.toolCallId) };
  if (t.name) call.name = cleanText(t.name);
  if (t.title) call.title = cleanText(t.title);
  if (t.kind) call.kind = t.kind;
  if (t.status) call.status = t.status;
  const free = { input: cleanJSON(t.rawInput), output: cleanJSON(t.rawOutput), content: encodeACP(t.content), locations: encodeACP(t.locations) };
  for (const [k, v] of Object.entries(free)) if (v !== undefined) call[k as keyof typeof free] = v;
  return call;
}
