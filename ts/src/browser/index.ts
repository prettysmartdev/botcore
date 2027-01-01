/**
 * What a browser needs to follow agents live: the types of events, and a reader for the
 * server-sent events of a BFF, which `@botcore/sdk/bff` or the Go SDK's `bff` serves on the app's
 * own origin. It is the only part of the SDK that works in a browser. It talks to the app's
 * backend and never to botcore, so it has no token.
 *
 * ```ts
 * import { Feed } from "@botcore/sdk/browser";
 *
 * for await (const update of new Feed(`/botcore/events?thread=${thread}`, { start: "beginning" })) {
 *   if ((update.type === "event" || update.type === "text") && update.text) show(update.text);
 * }
 * ```
 *
 * @packageDocumentation
 */

export type { StepText } from "../core/index.js";
export { Feed, readEvents, RequestError } from "./feed.js";
export type { Event, FeedOptions, FeedState, RequestOptions, Update } from "./feed.js";
