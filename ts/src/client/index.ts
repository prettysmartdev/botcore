/**
 * What an app or service uses to talk to botcore: create threads, send them input, answer their
 * questions, cancel, delete and read their events, and define the bots that threads can start
 * from.
 *
 * ```ts
 * import { Client } from "@botcore/sdk/client";
 *
 * const client = new Client({ url: "http://localhost:8080", token: "dev" });
 * const thread = await client.create({ scope: ["acme"], runtime: "greeter" });
 * const { turn } = await client.submit(thread, "Hello");
 * ```
 *
 * @packageDocumentation
 */

import "../guard/client.js";

export { BotcoreError, hasCode, isRetryable, isUnreachable, Texts } from "../core/index.js";
export type { EarlyText, ErrorCode, Event, Grant, Message, Selector, StepText, Update, Verb } from "../core/index.js";
export type {
  ConnectedRunner,
  Effect,
  NameFilter,
  Runtime,
  RuntimeInfo,
  StepStatus,
  StepSummary,
  Tenant,
  ThreadFilter,
  ThreadStatus,
  ThreadSummary,
  TurnStatus,
  TurnSummary,
} from "../core/index.js";
export { Client } from "./client.js";
export type { Answered, Bot, CallOptions, Config, Input, NewThread, Page, PageOptions, RunnerPage, RuntimePage, Submitted, TenantPage, ThreadPage, TurnPage } from "./client.js";
export type { SubscribeOptions, Subscription } from "./subscribe.js";
