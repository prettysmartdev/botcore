import { isIPv4, isIPv6 } from "node:net";
import { BotcoreError, quote } from "../core/index.js";

// The rule is written out, because the URL parsers of Go and of JavaScript don't agree on odd
// ones. The SDK for Go has the same expressions.
const baseURL = /^https?:\/\/(?:[a-z0-9._~!$&'()*+,;=:%-]*@)?(?:([a-z0-9._-]+)|\[([0-9a-f:.]+)\])(?::([0-9]*))?(?:\/[!-~]*)?$/i;
/** A host that a browser and Node read as an IPv4 address. */
const numeric = /^(?:.*\.)?(?:[0-9]+|0x[0-9a-f]*)\.?$/i;

/** Refuses what can't be botcore's base URL. No retry heals that, so it is an error at once. */
export function checkURL(url: string): void {
  if (!isBaseURL(url)) {
    throw new BotcoreError("invalid", `${quote(url)} is not a URL of botcore; it has to be like http://localhost:8080`);
  }
}

function isBaseURL(url: string): boolean {
  const m = baseURL.exec(url);
  if (!m || /[?#\\]/.test(url) || url.replace(/%[0-9a-f]{2}/gi, "").includes("%")) return false;
  const [, host, ip6, port] = m;
  if (Number(port ?? 0) > 65_535) return false;
  if (ip6 ? !isIPv6(ip6) : numeric.test(host!) && !isIPv4(host!)) return false;
  return URL.canParse(url); // it knows more of names that begin with "xn--"
}
