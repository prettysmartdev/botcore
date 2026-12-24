/**
 * Connects agent code to botcore. Wrap an agent loop with {@link custom}, or implement
 * {@link Runtime} where instances need opening and closing, and hand it to {@link run}.
 * botcore then sends turns, and keeps what they do so that another runner can carry on if
 * this one is lost.
 *
 * ```ts
 * import { custom, run } from "@botcore/sdk/runtime";
 *
 * const agent = custom("greeter", { replay: true, park: true }, async (turn) => {
 *   const name = await turn.ask<string>("name", { text: "What's your name?" });
 *   const text = await turn.step("greet", "pure", () => callModel(`Greet ${name}`));
 *   turn.setResult({ text });
 * });
 * await run({ url: "http://localhost:8080", token: "dev", runtimes: [agent] });
 * ```
 *
 * @packageDocumentation
 */

import "../guard/runtime.js";

export { BotcoreError, hasCode } from "../core/index.js";
export type { ErrorCode, Event, Message } from "../core/index.js";
export type { Logger } from "./log.js";
export { run } from "./runner.js";
export type { Config } from "./runner.js";
export { custom, StepError } from "./runtime.js";
export type {
  CallOptions,
  Capabilities,
  Child,
  ChildResult,
  Effect,
  Question,
  Ref,
  Runtime,
  Session,
  StepFunction,
  Thread,
  Turn,
} from "./runtime.js";
export type { Step } from "./step.js";
