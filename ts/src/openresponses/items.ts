import { errorText, toError } from "../core/index.js";
import type { Event, Message } from "../core/index.js";
import type { Turn } from "../runtime/index.js";

/** The events of this package. The package's documentation describes their data. */
export const eventType = {
  items: "openresponses.items",
  message: "message",
  reasoning: "reasoning",
  toolCall: "tool.call",
  toolResult: "tool.result",
  usage: "usage",
  extension: "x.", // followed by the type
} as const;

/**
 * The output of a call whose turn ended before it had one. Whether the tool ran isn't known here,
 * so it doesn't claim either.
 */
export const noResult = "The turn ended before this call had a result. The tool may or may not have run.";

/** An item as the endpoint sent it. */
export type Raw = unknown;

/** What the package reads of an item. The rest stays in the raw form. */
export interface Item {
  type: string;
  id: string;
  /** What a message says, and why the model refused, if it did. */
  text: string;
  refusal: string;
  summary: string;
  callId: string;
  name: string;
  arguments: string;
}

type Fields = Record<string, unknown>;

/** Reads a JSON object. As in Go, null is one without fields. */
export function fields(value: unknown): Fields {
  if (value === null) return {};
  // A number that decodeExactJSON kept as it was is an object too, without a prototype.
  if (typeof value !== "object" || Object.getPrototypeOf(value) !== Object.prototype) throw new Error("it is not a JSON object");
  return value as Fields;
}

/** Reads a field that has to be a string, and is empty if it isn't there. */
export function stringField(of: Fields, name: string): string {
  const value = of[name] ?? "";
  if (typeof value !== "string") throw new Error(`"${name}" is not a string`);
  return value;
}

export function listField(of: Fields, name: string): unknown[] {
  const value = of[name] ?? [];
  if (!Array.isArray(value)) throw new Error(`"${name}" is not a list`);
  return value;
}

export function failure(what: string, err: unknown): Error {
  return new Error(`openresponses: ${what}: ${errorText(toError(err))}`, { cause: err });
}

export function parseItem(raw: Raw): Item {
  const item: Item = { type: "", id: "", text: "", refusal: "", summary: "", callId: "", name: "", arguments: "" };
  // The type decides how to read the rest: an item the package doesn't know can use the same
  // field names for something else.
  let of: Fields;
  try {
    of = fields(raw);
    item.type = stringField(of, "type") || (stringField(of, "role") && "message");
  } catch (err) {
    throw failure("reading an item", err);
  }
  switch (item.type) {
    case "message":
    case "reasoning":
    case "function_call":
    case "function_call_output":
      try {
        item.id = stringField(of, "id");
        item.callId = stringField(of, "call_id");
        item.name = stringField(of, "name");
        item.arguments = stringField(of, "arguments");
        item.summary = parts(of, "summary").map((p) => p.text).filter(Boolean).join("\n\n");
      } catch (err) {
        throw failure(`reading a ${item.type} item`, err);
      }
      break;
    default:
      if (typeof of.id === "string") item.id = of.id; // only a label, so another type is no error
  }
  if (item.type === "message") readContent(of, item);
  if (item.type === "function_call" && (!item.callId || !item.name)) {
    throw new Error("openresponses: a function_call item has no call_id or no name");
  }
  return item;
}

function parts(of: Fields, name: string) {
  return listField(of, name).map((value) => {
    const part = fields(value);
    return { type: stringField(part, "type"), text: stringField(part, "text"), refusal: stringField(part, "refusal") };
  });
}

function readContent(of: Fields, item: Item): void {
  let content;
  try {
    content = parts(of, "content");
  } catch {
    if (typeof of.content === "string") item.text = of.content;
    return;
  }
  for (const p of content) {
    if (p.type === "output_text" || p.type === "text") item.text += p.text;
    else if (p.type === "refusal") item.refusal += p.refusal;
  }
}

/**
 * Makes an input item. The protocol knows only four roles, so a message with any other, such as
 * "child", comes from the user.
 */
export function messageItem({ role, text }: Message): Raw {
  const known = ["user", "system", "developer", "assistant"].includes(role);
  const type = role === "assistant" ? "output_text" : "input_text";
  return { content: [{ text, type }], role: known ? role : "user", type: "message" };
}

export function outputItem(callId: string, output: string): Raw {
  return { call_id: callId, output, type: "function_call_output" };
}

/** The items of the turns that ended, rebuilt from the log. */
export class Conversation {
  readonly items: Raw[] = [];
  #seq = 0; // the last event taken in
  #turn = "";
  #open: string[] = []; // calls without an output, oldest first

  /**
   * Takes in what was added to the log before the turn. Events of that turn itself, which earlier
   * attempts wrote, are left for later: the turn gets the same from its journal. No other turn of
   * the thread writes items once it has started, so reading can stop there.
   */
  async read(turn: Pick<Turn, "id" | "history">): Promise<void> {
    const events = turn.history(this.#seq)[Symbol.asyncIterator]();
    try {
      for (;;) {
        let next;
        try {
          next = await events.next();
        } catch (err) {
          throw failure("reading the thread's log", err);
        }
        if (next.done || next.value.turn === turn.id) break;
        try {
          this.#add(next.value);
        } catch (err) {
          throw failure(`reading event ${next.value.seq} (${next.value.type})`, err);
        }
        this.#seq = next.value.seq;
      }
    } finally {
      await events.return?.();
    }
    this.#closeCalls();
  }

  /** Takes in one event, or throws and changes nothing. */
  #add({ type, turn, data }: Event): void {
    switch (type) {
      case "turn.started": {
        if (turn === this.#turn) return; // another attempt, with the same input
        const of = fields(data);
        if (of.input === undefined || of.input === null) {
          throw new Error("it doesn't say what the input was, so the conversation can't be rebuilt");
        }
        const input = messages(of);
        this.#closeCalls();
        this.#turn = turn;
        this.items.push(...input);
        break;
      }
      case "turn.steered":
        this.items.push(...messages(fields(data)));
        break;
      case eventType.items: {
        const items = listField(fields(data), "items");
        const open = [...this.#open];
        for (const { type, callId } of items.map(parseItem)) {
          if (type === "function_call") open.push(callId);
          const answered = type === "function_call_output" ? open.indexOf(callId) : -1;
          if (answered >= 0) open.splice(answered, 1);
        }
        this.items.push(...items);
        this.#open = open;
      }
    }
  }

  /** Gives an output to the calls that a turn left without one. */
  #closeCalls(): void {
    this.items.push(...this.#open.map((id) => outputItem(id, noResult)));
    this.#open = [];
  }
}

/** Botcore's own events say in `input` what people sent. */
function messages(of: Fields): Raw[] {
  return listField(of, "input").map((m) => {
    const message = fields(m);
    return messageItem({ role: stringField(message, "role"), text: stringField(message, "text") });
  });
}
