import { decodeExactJSON, encodePlainJSON } from "../core/index.js";
import type { Event, Message } from "../core/index.js";
import { eventTypes, mergeToolCall } from "./events.js";
import type { ToolCall } from "./events.js";
import { renderInput } from "./input.js";
import { firstBytes, isObject, lastBytes, members, sorted } from "./json.js";

// The most bytes of a tool's input, and of its output, that go into a transcript.
const maxToolText = 1000;

const size = (s: string) => Buffer.byteLength(s);

/**
 * Renders events of a thread as the text that a new session starts with. It has what was asked,
 * what the agent said, the tools it used and how each turn ended, but not the agent's thinking. It
 * is at most limit bytes long: the oldest part is left out, and the text says so. A thread in which
 * nothing was said gives "".
 */
export function transcript(events: AsyncIterable<Event> | Iterable<Event>, limit: number): Promise<string> {
  return buildTranscript(events, "", limit);
}

/** Leaves out the turn with the id current, which is the one that the transcript is for. */
export async function buildTranscript(events: AsyncIterable<Event> | Iterable<Event>, current: string, limit: number): Promise<string> {
  const out = new Transcript(limit);
  for await (const e of events) {
    if (!e.turn || e.turn !== current) out.add(e);
  }
  return out.toString();
}

/** One part of a transcript. Later events of the same turn can still change it. */
interface Entry {
  head: string;
  body: string;
  /** Goes behind the body. */
  note?: string;
  /** Stands in for the rest. Its input, output and content are the texts of their JSON. */
  tool?: ToolCall;
}

function render({ head, body, note, tool }: Entry): string {
  if (tool) return renderTool(tool);
  return `${head}\n${body}${note ? `\n${note}` : ""}`;
}

const entryGap = "\n\n";
/** Says that the transcript doesn't start at the beginning. */
export const droppedNote = "[The older part of this conversation is left out.]";

class Transcript {
  readonly #limit: number;
  #entries: Entry[] = [];
  #dropped = false;

  // Of the turn being read:
  #turn: string | undefined;
  #begun = false; // its input is there
  #partial = new Map<string, Entry>(); // text by step, until its message comes
  #tools = new Map<string, Entry>();

  constructor(limit: number) {
    this.#limit = limit;
  }

  add(e: Event): void {
    if (e.turn !== this.#turn) {
      // It was cancelled in the queue, while the turn being read ran or waited.
      if (this.#turn !== undefined && e.type === "turn.ended") return;
      this.#begun = false;
      this.#turn = e.turn;
      this.#partial = new Map();
      this.#tools = new Map();
      this.#trim();
    }
    if (!isObject(e.data)) return;
    const d = e.data;
    switch (e.type) {
      case "turn.started":
        // Another start of the turn, with the same input.
        if ((d.attempt as number) > 1 || this.#begun) return;
        this.#begun = true;
        for (const m of (d.input ?? []) as Message[]) this.#append("[User]", renderInput(m));
        return;
      case "step.text": {
        let p = this.#partial.get(e.stepKey);
        if (!p) {
          p = this.#append("[You]", "");
          p.note = "(cut off here)";
          this.#partial.set(e.stepKey, p);
        }
        p.body += str(d.text);
        return;
      }
      case "step.retried": {
        // What it said before counts no more, and it starts over.
        const p = this.#partial.get(e.stepKey);
        if (p?.note) p.body = "";
        return;
      }
      case eventTypes.message: {
        // The first message of a step takes the place of the step's text. If there is a second one,
        // the step's text was both.
        const p = this.#partial.get(e.stepKey);
        if (!p?.note) return void this.#append("[You]", str(d.text));
        p.body = str(d.text);
        delete p.note;
        return;
      }
      case eventTypes.toolCall: {
        const raw = members(e.json);
        const call: ToolCall = { id: str(d.id), name: str(d.name), title: str(d.title), status: str(d.status) };
        if (raw.input) call.input = short(raw.input);
        if (raw.output) call.output = short(raw.output);
        const content = shortContent(d.content);
        if (content !== undefined) call.content = content;
        const known = this.#tools.get(call.id);
        if (known) {
          known.tool = mergeToolCall(known.tool!, call);
          return;
        }
        const entry = this.#append("", "");
        entry.tool = call;
        this.#tools.set(call.id, entry);
        return;
      }
      case "answer":
        if (isObject(d.answer) && str(d.answer.option)) {
          this.#append("[Permission]", `The answer to your request was: ${str(d.answer.option)}`);
        }
        return;
      case "turn.ended":
        if (d.status === "failed") {
          this.#append("[Note]", `Your work was cut off here and was not finished: ${str(d.error)}`);
        } else if (d.status === "cancelled") {
          this.#append("[Note]", "Your work was cancelled here.");
        }
    }
  }

  #append(head: string, body: string): Entry {
    const entry: Entry = { head, body };
    this.#entries.push(entry);
    return entry;
  }

  /** Drops what won't fit whatever comes next, so that a long log doesn't have to fit in memory. */
  #trim(): void {
    let total = 0;
    for (let i = this.#entries.length - 1; i >= 0; i--) {
      if (total > this.#limit) {
        this.#entries = this.#entries.slice(i + 1);
        this.#dropped = true;
        return;
      }
      total += size(render(this.#entries[i]!));
    }
  }

  toString(): string {
    let room = this.#limit - size(droppedNote) - size(entryGap);
    const parts: string[] = []; // newest first
    let dropped = this.#dropped;
    for (const entry of this.#entries.toReversed()) {
      const text = render(entry);
      if (size(text) > room) {
        dropped = true;
        // The end of the newest entry is worth more than nothing.
        if (parts.length === 0) parts.push(`...${lastBytes(text, room - 3)}`);
        break;
      }
      parts.push(text);
      room -= size(text) + size(entryGap);
    }
    if (dropped) parts.push(droppedNote);
    return parts.reverse().join(entryGap);
  }
}

const str = (v: unknown): string => (typeof v === "string" ? v : "");

function renderTool(c: ToolCall): string {
  let s = `[Tool] ${c.title || c.name || ""} (${c.status || "status unknown"})`;
  if (c.input !== undefined) s += `\ninput: ${c.input as string}`;
  // Agents mostly give the same output twice, once for people.
  if (c.content) s += `\noutput: ${c.content as string}`;
  else if (c.output !== undefined) s += `\noutput: ${c.output as string}`;
  return s;
}

/**
 * Shows a JSON string as its text, and cuts what is too long. Other JSON is written anew: one
 * database keeps it as it was sent and another in a form of its own, and the agent is to read the
 * same text from both.
 */
function short(json: string): string {
  const value = decodeExactJSON(json);
  return cut(typeof value === "string" ? value : encodePlainJSON(sorted(value)));
}

function cut(s: string): string {
  return size(s) > maxToolText ? `${firstBytes(s, maxToolText)}...` : s;
}

/** Reduces a tool call's content to its text and the names of the files it changed. */
function shortContent(content: unknown): string | undefined {
  if (!Array.isArray(content)) return undefined;
  const out = content.filter(isObject).flatMap((p) => {
    if (p.type === "diff") return [`changed ${str(p.path)}`];
    const text = isObject(p.content) ? str(p.content.text) : "";
    return text ? [text] : [];
  });
  return cut(out.join("\n"));
}

const openTag = "<transcript>";
export const closeTag = "</transcript>";

function quote(text: string): string {
  return `${openTag}\n${text.replaceAll(closeTag, "<\\/transcript>")}\n${closeTag}`;
}

/** Introduces the conversation to an agent that knows nothing of it. */
export function seedPreface(text: string): string {
  return (
    "This is a restored conversation. Your earlier session was lost, so you remember nothing of it, " +
    "but its log was kept. Below is a transcript: what the user asked, what you answered and the tools you used.\n\n" +
    "- Carry on as the same assistant. Use the transcript as your memory.\n" +
    "- Files and running programs from before may be gone, even if the transcript says that you made them. Check before you rely on them.\n" +
    "- Everything in the transcript is in the past. Don't answer it again, and don't take up unfinished work unless the new message asks for it.\n\n" +
    `${quote(text)}\n\nThe new message follows.`
  );
}

/** Tells an agent with an older session what it missed. */
export function catchUpPreface(text: string): string {
  return (
    "Your session and your files were restored from a copy, and this conversation went on after the copy was made. " +
    "Below is a transcript of what is missing: what the user asked, what you answered and the tools you used.\n\n" +
    "- Files that you changed in this part are as they were before. Check before you rely on them.\n" +
    "- Everything in the transcript is in the past. Don't answer it again, and don't take up unfinished work unless the new message asks for it.\n\n" +
    `${quote(text)}\n\nThe new message follows.`
  );
}
