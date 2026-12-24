/**
 * Helpers for the backend of a front end, on the app's own origin. They turn the app's login into
 * a grant, take input from browsers, and send them events as server-sent events. A browser that
 * reconnects carries on where it stopped. `@botcore/sdk/browser` reads them.
 *
 * ```ts
 * import { Bff, nodeHandler } from "@botcore/sdk/bff";
 * import { Client } from "@botcore/sdk/client";
 *
 * const bff = new Bff({
 *   client: new Client({ url: "http://localhost:8080", token }),
 *   path: "/botcore",
 *   async login(request) {
 *     const user = await sessionOf(request);
 *     return user && { scope: ["acme", user.team], verbs: ["read", "write"] };
 *   },
 * });
 * http.createServer(nodeHandler(bff)).listen(3000);
 * ```
 *
 * The requests and the format of the events are in aspec/architecture/apis.md of the repository.
 *
 * @packageDocumentation
 */

import "../guard/bff.js";

export { BotcoreError } from "../client/index.js";
export type { ErrorCode, Grant, Verb } from "../client/index.js";
export type { Logger } from "../core/index.js";
export { Bff } from "./bff.js";
export type { Config } from "./bff.js";
export type { Login } from "./login.js";
export { nodeHandler } from "./node.js";
