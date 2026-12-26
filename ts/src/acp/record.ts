import { errorText, toError } from "../core/index.js";
import type { Step, Turn } from "../runtime/index.js";
import { refNames } from "./config.js";
import { eventTypes, extensionPrefix, mergeToolCall } from "./events.js";
import type { Permission, Result, Text, ToolCall } from "./events.js";
import { refuse } from "./arrivals.js";
import type { Arrivals, Done, PermissionRequest, Report } from "./arrivals.js";
import { isObject } from "./json.js";

/**
 * Stores what the agent sends during one prompt.
 *
 * There is always one step open, and it ends as soon as there is something worth storing: at the
 * end of a message, or when an update has waited for settle. Events commit when their step ends, so
 * a crash costs about a second of the log. A message is one step however long it takes, because its
 * text is stored while it is written.
 *
 * Once the turn has to stop, no new step can begin. The open one then takes everything that is still
 * to come.
 */
export class Recorder {
  /** The prompt's answer. */
  done: Done | undefined;

  readonly #signal: AbortSignal; // the turn's, or one that ends earlier
  readonly #turn: Turn;
  readonly #arrivals: Arrivals;
  readonly #session: string; // stored as refNames.prompted at the end, unless it is empty
  readonly #settle: number;
  readonly #tools = new Map<string, ToolCall>(); // titles and kinds seen so far, for questions
  #last = ""; // the last whole message

  readonly #asks: Promise<void>[] = [];
  readonly #asking = new AbortController(); // ends the questions
  #askError: unknown; // why a question got no answer

  constructor(signal: AbortSignal, turn: Turn, arrivals: Arrivals, session: string, settle: number) {
    this.#signal = signal;
    this.#turn = turn;
    this.#arrivals = arrivals;
    this.#session = session;
    this.#settle = settle;
  }

  /**
   * Stores everything up to the prompt's answer. It throws if something could not be stored, and
   * then the answer may still be to come.
   */
  async run(): Promise<void> {
    const stop = () => this.#asking.abort(this.#signal.reason);
    this.#signal.addEventListener("abort", stop);
    if (this.#signal.aborted) stop();
    try {
      for (let n = 1; !this.done; n++) {
        // Once, because what the agent does can't be repeated.
        await this.#turn.step(`acp/${n}`, "once", (step) => this.#fill(step), { signal: this.#signal });
      }
    } finally {
      this.#signal.removeEventListener("abort", stop);
      this.#asking.abort();
      await Promise.all(this.#asks);
    }
  }

  /** Waits for the prompt's answer and stores nothing. */
  async drain(): Promise<void> {
    while (!this.done) {
      await this.#arrivals.wait();
      const item = this.#arrivals.first!;
      this.#arrivals.drop();
      refuse(item);
      if (item.kind === "done") this.done = item;
    }
  }

  /** Does the work of one step. */
  async #fill(step: Step): Promise<void> {
    let pending: Report[] = []; // reports that wait to be stored
    let message = "";
    let id = ""; // the message's
    let due = Infinity;
    const flush = () => {
      for (const r of pending) step.emit(r.type, r.id, r.data);
      if (message) {
        this.#last = message;
        step.emit(eventTypes.message, id, { text: message } satisfies Text);
      }
      pending = [];
      message = "";
      id = "";
    };

    for (;;) {
      const item = this.#arrivals.first;
      if (!item) {
        if (performance.now() >= due) {
          if (!this.#signal.aborted) return flush();
          due = Infinity;
        }
        await this.#arrivals.wait(due);
        continue;
      }

      // Whatever is of another kind than what the step holds starts a new step, unless this is the
      // last one there can be.
      const cut =
        item.kind === "text" ? pending.length > 0 || (message !== "" && item.id !== id)
        : item.kind === "event" ? message !== ""
        // What led to the question has to come before it in the log.
        : item.kind === "permission" && (pending.length > 0 || message !== "");
      if (cut) {
        flush();
        if (!this.#signal.aborted) return;
      }
      this.#arrivals.drop();

      switch (item.kind) {
        case "text":
          id = item.id;
          message += item.text;
          step.text(item.text);
          break;
        case "event":
          if (item.type === eventTypes.toolCall) this.#know(item.data as ToolCall);
          add(pending, item);
          if (due === Infinity) due = performance.now() + this.#settle;
          break;
        case "permission":
          this.#ask(item.permission);
          break;
        case "done":
          flush();
          step.emit(eventTypes.stop, "", item.stop);
          if (!item.error && this.#session) step.setRef(refNames.prompted, this.#session);
          this.done = item;
          return;
      }
    }
  }

  /** Remembers what a call is about. */
  #know({ id, name, title, kind }: ToolCall): void {
    const about: ToolCall = { id, ...(name && { name }), ...(title && { title }), ...(kind && { kind }) };
    this.#tools.set(id, mergeToolCall(this.#tools.get(id) ?? { id }, about));
  }

  /**
   * Puts a request for permission to the thread's clients, without holding up the recording: the
   * agent may be doing something else meanwhile.
   */
  #ask({ question, signal, reply }: PermissionRequest): void {
    if (this.#asking.signal.aborted) return reply("");
    const { id } = question.tool_call;
    const tool_call = mergeToolCall(this.#tools.get(id) ?? { id }, question.tool_call);
    const key = `acp/ask/${this.#asks.length + 1}`;
    const over = new AbortController();
    const end = () => over.abort();
    const ask = async () => {
      this.#asking.signal.addEventListener("abort", end);
      signal.addEventListener("abort", end);
      if (signal.aborted) end();
      let option = "";
      try {
        option = await decide(over.signal, this.#turn, key, { ...question, tool_call });
      } catch (err) {
        if (!over.signal.aborted) this.#askError = err;
      } finally {
        this.#asking.signal.removeEventListener("abort", end);
        signal.removeEventListener("abort", end);
      }
      reply(option);
    };
    this.#asks.push(ask());
  }

  /** Decides how a turn ended that wasn't told to stop. */
  conclude(): void {
    const { error, stop } = this.done!;
    if (error) throw error;
    // The agent stopped because it was told to, or because it didn't get a permission.
    if (stop.reason === "cancelled") {
      if (!this.#askError) throw new Error("the agent stopped its work as cancelled");
      const why = errorText(toError(this.#askError));
      throw new Error(`the agent stopped, because its question got no answer: ${why}`, { cause: this.#askError });
    }
    this.#turn.setResult({ text: this.#last, stop_reason: stop.reason ?? "" } satisfies Result);
  }
}

// The events that each hold the whole state, so that only the last one counts.
const replacing = new Set<string>([
  eventTypes.plan,
  eventTypes.usage,
  eventTypes.mode,
  `${extensionPrefix}available_commands_update`,
  `${extensionPrefix}config_option_update`,
]);

/** Puts a report behind the others, or into an earlier one that it carries on or replaces. */
function add(pending: Report[], report: Report): void {
  const same = (r: Report | undefined) => r?.type === report.type && r.id === report.id;
  if (report.type === eventTypes.thinking) {
    // Thoughts keep their place between the other reports.
    const last = pending.at(-1);
    if (last && same(last)) {
      last.data = { text: (last.data as Text).text + (report.data as Text).text };
      return;
    }
  } else {
    const earlier = pending.find(same);
    if (earlier && report.type === eventTypes.toolCall) {
      earlier.data = mergeToolCall(earlier.data as ToolCall, report.data as ToolCall);
      return;
    }
    if (earlier && replacing.has(report.type)) {
      earlier.data = report.data;
      return;
    }
  }
  pending.push(report);
}

/**
 * Asks until the answer is one of the options. Any failure means that the agent gets no
 * permission.
 */
async function decide(signal: AbortSignal, turn: Turn, key: string, data: Permission): Promise<string> {
  const what = `The agent asks for permission: ${data.tool_call.title || data.tool_call.name || "a tool call"}`;
  let text = what;
  for (let attempt = 1; ; attempt++) {
    const answer = await turn.ask(attempt > 1 ? `${key}/${attempt}` : key, { text, data }, { signal });
    const option = isObject(answer) ? answer.option : answer; // a bare id is fine too
    if (data.options.some((o) => o.id === option)) return option as string;
    text = `The answer has to be {"option": id}, with the id of one of the options. ${what}`;
  }
}
