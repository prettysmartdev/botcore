import { BotcoreError, encodeJSON, errorText, toError } from "../core/index.js";
import type { Effect } from "../runtime/index.js";

const defaultMaxModelCalls = 50;
const defaultStallTimeout = 5 * 60_000;

/** Describes one agent. */
export interface Config {
  /** What threads refer to the runtime by. */
  name: string;
  /** Optional. A crashed or parked turn resumes only on the version that started it. */
  version?: string | undefined;

  /** The endpoint without its last part, "/responses". */
  baseUrl: string;
  /**
   * Sent as a bearer token. Leave it out for an endpoint without one, or one that takes it in a
   * header of its own.
   */
  apiKey?: string | undefined;
  /** Added to every request. */
  headers?: Record<string, string> | Headers;
  /** The name of the model. */
  model: string;
  /** The system prompt. It is sent with each request and is not part of the log. */
  instructions?: string;

  /** The tools that run here, as steps. */
  tools?: Tool[];
  /**
   * Definitions of tools the provider runs, added to the request as they are. See the
   * package's documentation for what that means.
   */
  hostedTools?: object[];
  /**
   * Added to the body of each request, for example `reasoning` or `temperature`. It can't set
   * what the package itself decides: `model`, `instructions`, `input`, `tools`, `stream` and
   * `store`, nor anything that keeps the conversation at the provider. If it has `include`, that
   * replaces the default, `["reasoning.encrypted_content"]`: some models refuse that value.
   * Without it a model that reasons may refuse its own items later.
   */
  extra?: Record<string, unknown>;

  /**
   * Limits the model calls in one turn. The default is 50. A turn that needs more fails with the
   * code `limit_exceeded`.
   */
  maxModelCalls?: number;
  /**
   * How long the endpoint may send nothing before the call fails, in milliseconds. The default
   * is 5 minutes, and `Infinity` means no limit. Node's own `fetch` gives up after 5 minutes
   * whatever this says, so to wait longer, also give a {@link Config.fetch} that does.
   */
  stallTimeout?: number;
  /**
   * Makes the requests. The default is the platform's `fetch`.
   *
   * The package never repeats a request by itself, so a failed one fails the turn. A model call
   * has no effect that a repeat would double, so a `fetch` that retries, for example on status
   * 429, is safe.
   */
  fetch?: typeof fetch;
}

/** A function the model can call. */
export interface Tool<Args = any> {
  name: string;
  description?: string;
  /** The JSON schema of the arguments. The default is an object without properties. */
  parameters?: object;
  /** Asks the endpoint to hold the model to the schema. */
  strict?: boolean;
  /** What running the tool does to the world. */
  effect: Effect;
  /**
   * Makes the turn ask before each call and wait for the answer. The question's data is
   * `{"tool":s,"call_id":s,"arguments":{...}}`. The answer `{"approve":true}`, or just `true`,
   * lets the tool run. Every other answer refuses the call, and the model is told, with the
   * answer's `reason` if it has one.
   */
  approval?: boolean;
  /**
   * Runs the tool. A string is given to the model as it is, and anything else as JSON.
   *
   * What it throws is given to the model too, as the call's result, and the model may then call
   * the tool again. So throw only if the tool did nothing. If it may have done something, throw a
   * `BotcoreError` with the code `outcome_unknown`: the turn then goes on as it does after a
   * crash.
   */
  run(call: ToolCall<Args>): unknown;
  /**
   * Optional. It is called when nobody knows whether `run` did its work: a `once` tool was
   * interrupted, or `run` said so itself. It looks the outcome up in the outside system, usually by
   * {@link ToolCall.idempotencyKey}, and returns what the model should be told, which can also be
   * that the call did not take effect. If it can't tell, it throws, and the turn fails with that.
   * Without `unknown` the turn fails with the code `outcome_unknown`.
   *
   * It must only look: it runs again if it is interrupted. The interrupted request may still be on
   * its way when it runs.
   */
  unknown?(call: ToolCall<Args>): unknown;
}

/** One call of a tool. */
export interface ToolCall<Args = unknown> {
  /** The model's id for the call. */
  id: string;
  /** The tool's name. */
  tool: string;
  /**
   * The arguments, decoded. They come from the model, so they need not match the tool's schema:
   * check them. An integer beyond Number.MAX_SAFE_INTEGER is a bigint.
   */
  args: Args;
  /**
   * Unique to the call, and the same each time the call runs and when {@link Tool.unknown} looks it
   * up.
   */
  idempotencyKey: string;
  /** Ends when the turn has to stop. */
  signal: AbortSignal;
}

/** A Config that was checked, with its defaults filled in. */
export interface Checked {
  name: string;
  version: string | undefined;
  tools: Map<string, Tool>;
  maxModelCalls: number;
  endpoint: Endpoint;
}

/** What is needed to make requests. */
export interface Endpoint {
  url: string;
  headers: Headers;
  /** The JSON of the request's body, without the input. */
  base: string;
  stallTimeout: number;
  fetch: typeof fetch;
}

const reserved = new Set([
  "model", "instructions", "input", "tools", "stream", "store", "previous_response_id", "conversation", "background",
]);

function invalid(why: string, cause?: unknown): BotcoreError {
  return new BotcoreError("invalid", `openresponses: ${why}`, "", { cause });
}

/** Throws unless the configuration can work. It copies what a later change could break. */
export function check(config: Config): Checked {
  const { name, version, model, maxModelCalls = defaultMaxModelCalls } = config;
  if (!name) throw invalid("the runtime needs a name");
  if (!model) throw invalid("the runtime needs a model");
  if (!Number.isInteger(maxModelCalls) || maxModelCalls < 1) throw invalid("maxModelCalls has to be a whole number above 0");
  const tools = new Map<string, Tool>();
  for (const tool of config.tools ?? []) {
    if (!tool.name || tools.has(tool.name)) throw invalid(`tool name ${JSON.stringify(tool.name ?? "")} is empty or used twice`);
    if (typeof tool.run !== "function") throw invalid(`tool "${tool.name}" has no run function`);
    if (!["pure", "idempotent", "once"].includes(tool.effect)) throw invalid(`tool "${tool.name}" has no effect`);
    tools.set(tool.name, tool);
  }
  return { name, version, tools, maxModelCalls, endpoint: endpoint(config) };
}

function endpoint(config: Config): Endpoint {
  const { apiKey, stallTimeout = defaultStallTimeout } = config;
  const url = URL.parse(config.baseUrl);
  if (!url || (url.protocol !== "http:" && url.protocol !== "https:")) throw invalid("baseUrl has to be an http or https URL");
  if (url.username || url.password) throw invalid("baseUrl can't hold a user or a password; send them in headers");
  if (!(stallTimeout > 0)) throw invalid("stallTimeout has to be above 0");
  url.pathname = `${url.pathname.replace(/\/+$/, "")}/responses`;
  url.hash = "";

  let headers: Headers;
  try {
    headers = new Headers(config.headers);
    headers.set("Content-Type", "application/json");
    headers.set("Accept", "text/event-stream");
    if (apiKey) headers.set("Authorization", `Bearer ${apiKey}`);
  } catch (err) {
    throw invalid("a header can't be sent as it is", err);
  }
  // Looked up at each call, so that a test or a tracer can replace the platform's.
  const send = config.fetch ?? ((input, init) => fetch(input, init));
  return { url: url.href, headers, base: requestBase(config), stallTimeout, fetch: send };
}

function requestBase({ model, instructions, tools = [], hostedTools = [], extra = {} }: Config): string {
  for (const key of Object.keys(extra)) {
    if (reserved.has(key)) throw invalid(`extra can't set "${key}"`);
  }
  const definitions = [
    ...tools.map((t) => ({
      type: "function",
      name: t.name,
      description: t.description ?? "",
      parameters: t.parameters ?? { type: "object", properties: {}, additionalProperties: false },
      strict: t.strict ?? false,
    })),
    ...hostedTools,
  ];
  try {
    return encodeJSON({
      include: ["reasoning.encrypted_content"],
      ...extra,
      model,
      stream: true,
      store: false,
      ...(instructions && { instructions }),
      ...(definitions.length > 0 && { tools: definitions }),
    });
  } catch (err) {
    throw invalid(`encoding the request: ${errorText(toError(err))}`, err);
  }
}
