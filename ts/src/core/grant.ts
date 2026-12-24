import { BotcoreError } from "./errors.js";

/**
 * Something a grant allows. No verb includes another.
 *
 * - `read`: to read threads and bots.
 * - `write`: to create, submit to, cancel and delete threads.
 * - `decide`: to answer the questions of agents.
 */
export type Verb = "read" | "write" | "decide";

/**
 * What a call may do: a scope to stay within, and verbs. An app builds one from its own
 * login. It can only narrow what the app's token allows.
 */
export interface Grant {
  /** The path of tenancy tiers. The first is the tenant. */
  scope: string[];
  verbs: Verb[];
}

/**
 * The grant as botcore's header Botcore-Grant has it, such as "read,write;acme/eng". Whatever is
 * in the grant, it can't become another one on the way: botcore refuses what isn't a verb.
 */
export function formatGrant({ scope, verbs }: Grant): string {
  if (!Array.isArray(scope) || !Array.isArray(verbs)) {
    throw new BotcoreError("invalid", "a grant has a list of verbs, and a scope that is a list of tiers");
  }
  return `${verbs.map(encodePart).join(",")};${scope.map(encodePart).join("/")}`;
}

function encodePart(part: unknown): string {
  try {
    if (typeof part === "string") return encodeURIComponent(part);
  } catch {
    // half of a character
  }
  throw new BotcoreError("invalid", "the verbs and tiers of a grant are strings of Unicode text");
}
