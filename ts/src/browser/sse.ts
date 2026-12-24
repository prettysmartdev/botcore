/** One server-sent event. */
export interface ServerSentEvent {
  name: string;
  data: string;
  /** The event's own id. It is undefined if it came without one. */
  id: string | undefined;
}

/**
 * Reads server-sent events out of a stream, as the HTML standard says. `waiting` is told whether it
 * waits for the server or for whoever takes the events. A comment ends a wait too.
 */
export async function* parse(body: ReadableStream<Uint8Array>, waiting: (now: boolean) => void): AsyncGenerator<ServerSentEvent, void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let rest = "";
  let name = "";
  let id: string | undefined;
  let data: string[] = [];
  try {
    for (;;) {
      waiting(true);
      const { done, value } = await reader.read();
      waiting(false);
      if (done) return; // an event that isn't complete doesn't count
      rest += decoder.decode(value, { stream: true });
      // A CR at the end may be half of a line's end.
      const lines = rest.split(/\r\n|\n|\r(?!$)/);
      rest = lines.pop()!;
      for (const line of lines) {
        if (line === "") {
          if (data.length > 0 || id !== undefined) yield { name: name || "message", data: data.join("\n"), id };
          name = "";
          id = undefined;
          data = [];
          continue;
        }
        const [, field, text = ""] = /^([^:]*)(?::[ ]?(.*))?$/s.exec(line)!;
        if (field === "event") name = text;
        else if (field === "data") data.push(text);
        else if (field === "id" && !text.includes("\0")) id = text;
      }
    }
  } finally {
    waiting(false);
    // Whoever stopped reading has no use for the rest, and a stream that is broken says so here again.
    await reader.cancel().catch(() => {});
  }
}
