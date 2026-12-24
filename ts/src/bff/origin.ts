import { BotcoreError } from "../core/index.js";

// A scheme and a host with its port. A browser leaves the usual port out, so one that has it would
// never be the same.
const origins = /^[a-z][a-z0-9+.-]*:\/\/[^/?#@*\s]+$/;
const usualPort = /^(http:\/\/.*:80|https:\/\/.*:443)$/;

/** Checks the `allowedOrigins` of a configuration, and returns them as a set. */
export function allowed(list: readonly string[] = []): ReadonlySet<string> {
  return new Set(list.map((origin) => {
    const o = origin.toLowerCase();
    if (!origins.test(o) || usualPort.test(o)) {
      const got = JSON.stringify(origin);
      throw new BotcoreError("invalid", `bff: allowedOrigins has ${got}; an origin is like https://app.example.com, without a path or the usual port`);
    }
    return o;
  }));
}

/**
 * Reports whether a page of another site sent the request. It goes by what a browser says and no
 * script can change: Sec-Fetch-Site and, from a browser that doesn't have it or on a page without
 * TLS, Origin. A request with neither is not from a page of another site, because a browser sends
 * Origin with every POST that comes from one.
 */
export function fromElsewhere({ headers, url }: Request, allowed: ReadonlySet<string>): boolean {
  const origin = (headers.get("Origin") ?? "").toLowerCase();
  if (allowed.has(origin)) return false;
  const site = headers.get("Sec-Fetch-Site");
  if (site !== null) return site !== "same-origin" && site !== "none";
  if (origin === "") return false;
  const host = headers.get("Host") ?? /^[^:/?#]+:\/\/([^/?#]*)/.exec(url)?.[1] ?? "";
  const from = origin.slice(origin.includes("://") ? origin.indexOf("://") + 3 : origin.length);
  return from === "" || from !== host.toLowerCase();
}
