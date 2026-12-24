import type { Client, Selector, Update } from "../client/index.js";
import { endFrame, frame, heartbeat } from "./format.js";
import type { Problem } from "./format.js";

/**
 * How much longer than the stream's age the connection to a browser that takes nothing can last,
 * in milliseconds. The BFF for Go has the same.
 */
const writeLimit = 15_000;

const limits = new WeakMap<Response, number>();

/** How long the answer may take to send, in milliseconds. Only a stream has a limit. */
export const sendingLimit = (response: Response): number | undefined => limits.get(response);

interface Options {
  cursor: string;
  start: "now" | "beginning";
  /** Ends when the browser has gone. */
  signal: AbortSignal;
  maxAge: number;
  heartbeat: number;
  /** What to tell the browser about an error. */
  problem(err: unknown): Problem;
}

/**
 * Subscribes and passes everything on as server-sent events. If the subscription is refused, it
 * throws, so that the answer can be an error.
 */
export async function eventStream(client: Client, selector: Selector, o: Options): Promise<Response> {
  const stop = new AbortController();
  const left = () => stop.abort(o.signal.reason);
  if (o.signal.aborted) left();
  o.signal.addEventListener("abort", left, { once: true });
  const updates = client.subscribe(selector, { cursor: o.cursor, start: o.start, signal: stop.signal })[Symbol.asyncIterator]();
  let first: IteratorResult<Update, void> | undefined;
  try {
    first = await updates.next();
  } catch (err) {
    o.signal.removeEventListener("abort", left);
    throw err;
  }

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
      let last = "";
      try {
        const next = first ?? (await updates.next());
        first = undefined;
        if (!next.done) {
          controller.enqueue(encoder.encode(frame(next.value)));
          beat.refresh();
          return;
        }
      } catch (err) {
        if (!stop.signal.aborted) last = endFrame(o.problem(err));
      }
      done();
      if (last) controller.enqueue(encoder.encode(last));
      controller.close();
    },
    cancel: done,
  });
  const response = new Response(body, {
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-store",
      "X-Accel-Buffering": "no", // nginx would hold the events back
    },
  });
  limits.set(response, o.maxAge + writeLimit);
  return response;
}
