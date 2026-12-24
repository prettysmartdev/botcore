import type { Client, Selector, Update } from "../client/index.js";
import { onAbort } from "../core/index.js";
import { endFrame, frame, heartbeat, loggedOut } from "./format.js";
import type { Problem } from "./format.js";
import type { OpenStream } from "./login.js";

/**
 * How long after the end of a stream the connection to a browser that takes nothing can last, in
 * milliseconds. The BFF for Go has the same.
 */
export const writeLimit = 15_000;

const ends = new WeakMap<Response, AbortSignal>();

/** Aborted when a stream is over, also if its browser hasn't taken all of it. Other answers have none. */
export const endOf = (response: Response): AbortSignal | undefined => ends.get(response);

interface Options {
  cursor: string;
  start: "now" | "beginning";
  /** Ends when the browser has gone. */
  signal: AbortSignal;
  maxAge: number;
  heartbeat: number;
  /** What to tell the browser about an error. */
  refusal(err: unknown): { status: number; problem: Problem };
  /** Called once, before botcore is asked. The signal ends with the stream, whatever ends it. */
  opened(signal: AbortSignal): void;
}

/**
 * Subscribes and passes everything on as server-sent events. If the subscription is refused, it
 * throws, so that the answer can be an error.
 */
export async function eventStream(client: Client, selector: Selector, stream: OpenStream, o: Options): Promise<Response> {
  const stop = new AbortController();
  const left = () => stop.abort(o.signal.reason);
  if (o.signal.aborted) left();
  o.signal.addEventListener("abort", left, { once: true });
  o.opened(stop.signal);
  let updates: AsyncIterator<Update, void>;
  let first: IteratorResult<Update, void> | undefined;
  try {
    updates = client.subscribe(selector, { cursor: o.cursor, start: o.start, signal: stop.signal })[Symbol.asyncIterator]();
    first = await updates.next();
  } catch (err) {
    o.signal.removeEventListener("abort", left);
    stop.abort();
    throw err;
  }
  // Only from here on. Until there is an answer, the browser is told when there is one.
  onAbort(stream.over, () => stop.abort());
  let place = o.cursor;
  /** What the browser gets if the BFF ends the stream. */
  const last = () => {
    if (stream.ending === "loggedOut") return loggedOut;
    return stream.ending === "moved" && place ? frame({ type: "reload", cursor: place }) : "";
  };

  const encoder = new TextEncoder();
  let beat: NodeJS.Timeout;
  let old: NodeJS.Timeout;
  const done = () => {
    clearTimeout(beat);
    clearTimeout(old);
    o.signal.removeEventListener("abort", left);
    stop.abort();
  };
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      old = setTimeout(() => stop.abort(), o.maxAge);
      beat = setTimeout(() => {
        // A browser that is behind has enough to read.
        if (controller.desiredSize! > 0) controller.enqueue(encoder.encode(heartbeat));
        beat.refresh();
      }, o.heartbeat);
    },
    // It is called when the browser can take more. So one that is slow slows the subscription
    // down, and botcore then leaves out early text.
    async pull(controller) {
      let end = "";
      try {
        const next = first ?? (await updates.next());
        first = undefined;
        if (!next.done && !stream.ending) {
          if (next.value.type !== "text") place = next.value.cursor;
          controller.enqueue(encoder.encode(frame(next.value)));
          beat.refresh();
          return;
        }
      } catch (err) {
        if (!stop.signal.aborted) {
          const { problem, status } = o.refusal(err);
          end = endFrame(problem, status);
        }
      }
      done();
      end ||= last();
      if (end) controller.enqueue(encoder.encode(end));
      controller.close();
    },
    cancel: done,
  });
  const response = new Response(body, {
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
      "X-Accel-Buffering": "no", // nginx would hold the events back
    },
  });
  ends.set(response, stop.signal);
  return response;
}
