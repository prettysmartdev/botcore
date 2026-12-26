import {
  BotcoreError, decodeExactJSON, decodeJSON, defaultLogger, encodePlainJSON, errorText, hasCode, Log, quote, readError, toError,
} from "../core/index.js";
import type { Effect, Runtime, Session, Step, Turn } from "../runtime/index.js";
import { clean, request } from "./client.js";
import type { Response } from "./client.js";
import { check } from "./config.js";
import type { Checked, Config, Tool, ToolCall } from "./config.js";
import { Conversation, eventType, failure, messageItem, outputItem, parseItem } from "./items.js";
import type { Item, Raw } from "./items.js";

/**
 * Makes the runtime for one agent. It throws an error with the code `invalid` if the configuration
 * can't work, and makes no request.
 *
 * It has all capabilities: a turn can be replayed, steered between model calls, and parked at an
 * approval.
 */
export function openResponses(config: Config): Runtime {
  const agent = check(config);
  return {
    name: agent.name,
    ...(agent.version !== undefined && { version: agent.version }),
    capabilities: { replay: true, steer: true, park: true },
    // The conversation is read from the log when a turn runs, so there are no refs to restore from.
    open: () => new LoopSession(agent),
  };
}

class LoopSession implements Session {
  readonly #agent: Checked;
  readonly #past = new Conversation();

  constructor(agent: Checked) {
    this.#agent = agent;
  }

  async runTurn(turn: Turn): Promise<void> {
    await this.#past.read(turn);
    await new Loop(this.#agent, turn, [...this.#past.items, ...turn.input.map(messageItem)]).run();
  }
}

/** The stored result of a tool step. */
interface ToolResult {
  output: string;
  error?: true;
  /** The tool said that it can't tell what happened. output is its error, and not for the model. */
  unknown?: true;
}

/**
 * Runs one turn. Everything it decides follows from the log and from results of steps, so a rerun
 * takes the same way.
 */
class Loop {
  readonly #agent: Checked;
  readonly #turn: Turn;
  readonly #items: Raw[];

  constructor(agent: Checked, turn: Turn, items: Raw[]) {
    this.#agent = agent;
    this.#turn = turn;
    this.#items = items;
  }

  async run(): Promise<void> {
    const { maxModelCalls } = this.#agent;
    for (let n = 0; n < maxModelCalls; n++) {
      this.#items.push(...(await this.#turn.steer(`steer/${n}`)).map(messageItem));
      const output = await this.#callModel(n);
      this.#items.push(...output);
      const items = output.map(parseItem);
      const calls = items.filter((it) => it.type === "function_call");
      if (calls.length === 0) {
        this.#turn.setResult(resultOf(items));
        return;
      }
      for (const [i, call] of calls.entries()) {
        this.#items.push(outputItem(call.callId, await this.#callTool(`${n}/${i}/${call.callId}`, call)));
      }
    }
    throw new BotcoreError(
      "limit_exceeded",
      `openresponses: the turn made ${maxModelCalls} model calls and is not finished`,
      "raise the runtime's limit on model calls if the task needs more",
    );
  }

  async #callModel(n: number): Promise<Raw[]> {
    const { items } = await this.#turn.step(`model/${n}`, "pure", async (step) => {
      const response = await request(this.#agent.endpoint, this.#items, step.signal, (chunk) => step.text(chunk));
      emitResponse(step, response);
      return { items: response.output };
    });
    return items;
  }

  /**
   * Runs a tool, or finds out why it can't be run, and returns what the model is told. place names
   * the call in the turn, the same on every run.
   */
  async #callTool(place: string, item: Item): Promise<string> {
    const key = `tool/${place}`;
    const tool = this.#agent.tools.get(item.name);
    if (!tool) return this.#skip(key, item, `There is no tool named ${quote(item.name)}.`);
    const written = item.arguments.trim() === "" ? "{}" : item.arguments;
    if (!isJSON(written)) return this.#skip(key, item, "The arguments are not valid JSON, so the tool did not run.");
    if (tool.approval) {
      const answer = await this.#turn.ask(`approve/${place}`, {
        text: `Run the tool ${quote(tool.name)} with ${written}?`,
        data: { arguments: decodeExactJSON(written), call_id: item.callId, tool: tool.name },
      });
      const { approved, reason } = readApproval(answer);
      if (!approved) {
        return this.#skip(key, item, `The call was not approved, so the tool did not run.${reason && ` Reason: ${reason}`}`);
      }
    }

    const call = (signal: AbortSignal) => ({
      id: item.callId,
      tool: tool.name,
      args: decodeJSON(written), // each time anew, so that a tool can change it
      idempotencyKey: `${this.#turn.id}/${key}`,
      signal,
    });
    const log = logOf(this.#turn).with({ tool: tool.name, call: item.callId });
    let lost: unknown;
    try {
      const result = await this.#toolStep(key, tool.effect, item, (step) => runTool(tool, call(step.signal), step, log));
      if (!result.unknown) return result.output;
      lost = new BotcoreError("outcome_unknown", `the outcome is unknown: ${result.output}`);
    } catch (err) {
      if (!hasCode(err, "outcome_unknown")) throw err;
      lost = err;
    }
    const what = `tool ${quote(tool.name)}, call ${item.callId}`;
    if (!tool.unknown) throw failure(what, lost);
    const { output } = await this.#toolStep(`${key}/unknown`, "pure", item, async ({ signal }) => {
      let found: unknown;
      try {
        found = await tool.unknown!(call(signal));
      } catch (err) {
        throw failure(`looking up the outcome of ${what}`, err);
      }
      return encodeOutput(found, log);
    });
    return output;
  }

  /** Records what the model is told about a call that isn't run. */
  async #skip(key: string, item: Item, text: string): Promise<string> {
    const { output } = await this.#toolStep(`${key}/skipped`, "pure", item, () => ({ output: clean(text), error: true }));
    return output;
  }

  /** Runs fn as a step and logs the output it gives the call. */
  #toolStep(key: string, effect: Effect, item: Item, fn: (step: Step) => Promise<ToolResult> | ToolResult): Promise<ToolResult> {
    return this.#turn.step(key, effect, async (step) => {
      const result = await fn(step);
      if (result.unknown) return result;
      const { output, error } = result;
      step.emit(eventType.items, "", { items: [outputItem(item.callId, output)] });
      step.emit(eventType.toolResult, item.callId, { call_id: item.callId, name: item.name, output, error });
      return result;
    });
  }
}

/** The text of all messages, or the refusals if there is nothing else. */
function resultOf(items: Item[]): string {
  const said = (field: "text" | "refusal") => items.map((it) => it[field]).filter(Boolean);
  const texts = said("text");
  return (texts.length > 0 ? texts : said("refusal")).join("\n\n");
}

/** Adds a model call's events to its step. It throws if an item can't be read, so nothing is stored. */
function emitResponse(step: Step, { id, model, output, usage, extensions }: Response): void {
  for (const { type, data } of extensions) step.emit(eventType.extension + type, "", data);
  if (output.length > 0) step.emit(eventType.items, "", { items: output });
  for (const raw of output) {
    const item = parseItem(raw);
    switch (item.type) {
      case "message":
        step.emit(eventType.message, item.id, { role: "assistant", text: item.text, refusal: item.refusal || undefined });
        break;
      case "reasoning":
        if (item.summary) step.emit(eventType.reasoning, item.id, { text: item.summary });
        break;
      case "function_call":
        step.emit(eventType.toolCall, item.callId, { arguments: item.arguments, call_id: item.callId, name: item.name });
        break;
      default:
        step.emit(eventType.extension + item.type, item.id, raw);
    }
  }
  if (usage !== undefined) step.emit(eventType.usage, "", { model, response_id: id, usage });
}

// What the model is told if the tool's own code breaks when its error or its result is read. The SDK
// of every language says the same, so what broke is only in the runner's log.
const unreadableError = "The tool failed, and its error can't be read.";
const unreadableResult = "The tool ran, but its result can't be written as JSON.";

/** The log of the turn's runner. */
function logOf(turn: Turn): Log {
  const { log } = turn as { log?: unknown };
  return log instanceof Log ? log : new Log(defaultLogger);
}

async function runTool(tool: Tool, call: ToolCall, step: Step, log: Log): Promise<ToolResult> {
  let value: unknown;
  try {
    value = await tool.run(call);
  } catch (err) {
    // The tool was probably cut short, because the turn has to stop or the runner stood still. That
    // is no result.
    if (step.signal.aborted || step.interrupted) throw err;
    // Its getters are the tool's code, and can throw. The model hears that the tool failed.
    let e: Error;
    try {
      e = readError(err);
    } catch (broken) {
      log.warn("the error of a tool can't be read", { error: toError(broken) });
      return { output: unreadableError, error: true };
    }
    const why = errorText(e);
    if (hasCode(e, "outcome_unknown")) return { output: clean(why), unknown: true };
    return { output: clean(`The tool failed: ${why}`), error: true };
  }
  return encodeOutput(value, log);
}

/**
 * Turns what a tool returned into text. The tool has done its work by then, so a value that can't be
 * encoded is reported to the model and not as a failure of the step.
 */
function encodeOutput(value: unknown, log: Log): ToolResult {
  if (typeof value === "string") return { output: clean(value) };
  try {
    return { output: encodePlainJSON(value) };
  } catch (err) {
    log.warn("the result of a tool can't be written as JSON", { error: toError(err) });
    return { output: unreadableResult, error: true };
  }
}

/** Reads the answer to an approval. Only a clear yes is one. */
function readApproval(answer: unknown): { approved: boolean; reason: string } {
  if (typeof answer === "boolean" || answer === null) return { approved: answer === true, reason: "" };
  const { approve, reason } = (answer ?? {}) as { approve?: unknown; reason?: unknown };
  if (typeof approve !== "boolean" || typeof (reason ?? "") !== "string") {
    return { approved: false, reason: "the answer could not be read as an approval." };
  }
  return { approved: approve, reason: (reason ?? "") as string };
}

function isJSON(text: string): boolean {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}
