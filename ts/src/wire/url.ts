import { BotcoreError, quote } from "../core/index.js";

/** Refuses what can't be botcore's base URL. No retry heals that, so it is an error at once. */
export function checkURL(url: string): void {
  if (!/^https?:\/\/[^/]/i.test(url) || /[?#\s\\]/.test(url) || !URL.canParse(url)) {
    throw new BotcoreError("invalid", `${quote(url)} is not a URL of botcore; it has to be like http://localhost:8080`);
  }
}
