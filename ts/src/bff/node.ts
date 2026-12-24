import type { IncomingMessage, ServerResponse } from "node:http";

import { onAbort, timer } from "../core/index.js";
import type { Bff } from "./bff.js";
import { endOf, writeLimit } from "./stream.js";

/**
 * Serves a BFF with `node:http`, or as a handler of Express and others like it. Put it before
 * whatever reads the bodies of requests. `login` gets Node's request as its context, which has
 * what the app's own middleware put there, such as a session.
 *
 * ```ts
 * http.createServer(nodeHandler(bff)).listen(3000);
 * app.use("/botcore", nodeHandler(bff));
 * ```
 *
 * The URL of the Request that `login` gets has the host "localhost". The real one is in the
 * header Host.
 */
export function nodeHandler(bff: Bff<IncomingMessage> | Bff): (req: IncomingMessage, res: ServerResponse) => void {
  return (req, res) => {
    const gone = new AbortController();
    res.once("close", () => gone.abort());
    respond(bff as Bff<IncomingMessage>, req, res, gone.signal).catch(() => res.destroy());
  };
}

async function respond(bff: Bff<IncomingMessage>, req: IncomingMessage, res: ServerResponse, signal: AbortSignal): Promise<void> {
  const headers = new Headers();
  for (const [name, values] of Object.entries(req.headersDistinct)) for (const v of values ?? []) headers.append(name, v);
  const method = req.method ?? "GET";
  const body = method === "GET" || method === "HEAD" ? null : bodyOf(req);
  // The path is put behind the host as it is, so that one like //host/events stays a path.
  const url = req.url?.startsWith("/") ? literal(req.url) : "/";
  const response = await bff.handle(new Request(`http://localhost${url}`, { method, headers, body, signal, duplex: "half" }), req);
  // Someone who takes nothing would keep the connection of a stream that is over. What is written
  // waits for the browser, and so does the end of it.
  const end = endOf(response);
  if (end) {
    onAbort(end, () => {
      if (signal.aborted) return; // the browser has gone
      const late = timer(() => res.destroy(), writeLimit);
      for (const event of ["finish", "close"]) res.once(event, () => clearTimeout(late));
    });
  }
  res.writeHead(response.status, Object.fromEntries(response.headers));
  const reader = response.body!.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!res.write(value) && !signal.aborted) {
      await new Promise<void>((resolve) => {
        const go = () => {
          res.off("drain", go);
          signal.removeEventListener("abort", go);
          resolve();
        };
        res.once("drain", go);
        signal.addEventListener("abort", go, { once: true });
      });
    }
    if (signal.aborted) return reader.cancel();
  }
  res.end();
}

/**
 * Keeps a Request from changing the path. It would resolve segments like "..", so they become
 * empty ones, which no path of a BFF has, and it would take a backslash for a slash.
 */
function literal(url: string): string {
  const [path, query] = [/^[^?]*/.exec(url)![0], /\?.*$/s.exec(url)?.[0] ?? ""];
  return path.replaceAll("\\", "%5C").replace(/(?<=\/)(?:\.|%2e){1,2}(?=\/|$)/gi, "") + query;
}

/** The body of a request. If it isn't read to its end, the rest is thrown away and the connection stays. */
function bodyOf(req: IncomingMessage): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      req.on("data", (chunk: Uint8Array) => {
        controller.enqueue(chunk);
        if (controller.desiredSize! <= 0) req.pause();
      });
      req.once("end", () => controller.close());
      req.once("error", (err) => controller.error(err));
      req.pause();
    },
    pull: () => void req.resume(),
    cancel() {
      req.removeAllListeners("data").removeAllListeners("end");
      req.resume();
    },
  });
}
