/**
 * A ready-made runtime for any model behind an Open Responses endpoint (`POST
 * {baseUrl}/responses`, streamed as server-sent events). It runs the agent loop: call the
 * model, run the tools it asks for, call it again with their results, until it asks for none.
 *
 * ```ts
 * import { openResponses } from "@botcore/sdk/openresponses";
 * import { run } from "@botcore/sdk/runtime";
 *
 * const agent = openResponses({
 *   name: "support",
 *   version: "2026-12-01", // change it with the tools
 *   baseUrl: "https://api.example.com/v1",
 *   apiKey: process.env.MODEL_API_KEY,
 *   model: "some-model",
 *   tools: [
 *     {
 *       name: "refund",
 *       description: "Refund an order in full.",
 *       parameters: { type: "object", properties: { order: { type: "string" } }, required: ["order"] },
 *       effect: "once",
 *       approval: true,
 *       run: ({ args, idempotencyKey, signal }) => refund(args.order, idempotencyKey, signal),
 *     },
 *   ],
 * });
 * await run({ url: "http://localhost:8080", token: "dev", runtimes: [agent] });
 * ```
 *
 * ## Durability
 *
 * Each model call is a `pure` step and each tool call is a step with the tool's own effect. A
 * turn that lost its runner runs again from the top on another one: the steps that finished
 * give their stored results, and the work goes on from there. Tool calls run one at a time, in
 * the order the model gave them.
 *
 * Nothing is kept at the endpoint. Every request says `store: false`, asks for the encrypted
 * reasoning, and carries the whole conversation as the raw items the endpoint sent. Those items
 * are in the thread's log, so any runner can rebuild the conversation from the log alone. An
 * open session keeps what it already read as a cache and reads only what is new.
 *
 * The keys of the steps are, for the n-th model call of a turn and the i-th tool call it asked
 * for, both from 0:
 *
 * ```text
 * steer/n                      input that was sent while the turn ran
 * model/n                      the model call
 * approve/n/i/<call_id>        the question, if the tool needs approval
 * tool/n/i/<call_id>           the tool
 * tool/n/i/<call_id>/skipped   a call that was refused or could not be run
 * tool/n/i/<call_id>/unknown   Tool.unknown, looking up a lost outcome
 * ```
 *
 * Changing the tools or updating this package can change the steps of a turn that is under way.
 * Set {@link Config.version}, and change it with them, to have such a turn finish on a runner
 * that still has the old version.
 *
 * The Go SDK's package has the same steps and the same events.
 *
 * ## Events
 *
 * Besides botcore's own, a thread's log gets these events. The first is what the conversation is
 * rebuilt from; the others are for readers. The id is that of the endpoint's item, or the call's
 * id for the two about tools.
 *
 * ```text
 * openresponses.items  {"items":[...]}  raw items the step added to the conversation
 * message              {"role":"assistant","text":s,"refusal":s}  refusal is left out if empty
 * reasoning            {"text":s}  the summary, if there is one
 * tool.call            {"call_id":s,"name":s,"arguments":s}
 * tool.result          {"call_id":s,"name":s,"output":s,"error":true}  error is left out if false
 * usage                {"response_id":s,"model":s,"usage":{...}}  usage as the endpoint sent it
 * x.<type>             an item or a stream event this package doesn't know, as it was sent
 * ```
 *
 * The text of a message also goes out while the model writes it. What people said is in
 * botcore's own `turn.started` and `turn.steered` events.
 *
 * If a turn ends while a tool call has no result, because it failed or was cancelled, later
 * requests give that call an output that says so. Endpoints refuse a call without an output.
 *
 * ## Protocol coverage
 *
 * Covered: streamed and plain JSON responses; `message`, `reasoning`, `function_call` and
 * `function_call_output` items; text deltas; the terminal events `response.completed`,
 * `response.failed`, `response.incomplete` and `error`; and a stream closed by `[DONE]`. Items
 * are stored whole, with every field the package doesn't know. When they are sent back, a number
 * has the precision of a JavaScript number, or of a 64-bit integer.
 *
 * It was tried with one real endpoint, Ollama's: aspec/devops/localdev.md says with what.
 *
 * Tools that the provider runs on its side can be offered with {@link Config.hostedTools}.
 * botcore can't journal them: they run inside the model call, so if that call is interrupted and
 * repeated, they run again. Their items pass through. One that waits for an answer, such as a
 * hosted tool's own approval request, isn't supported.
 *
 * Not covered: input other than text, tool output other than text, background responses, and
 * conversations stored by the provider.
 *
 * @packageDocumentation
 */

import "../guard/openresponses.js";

export { ModelCallError } from "./client.js";
export type { Config, Tool, ToolCall } from "./config.js";
export { openResponses } from "./loop.js";
