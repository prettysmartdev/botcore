/**
 * Runs any agent that speaks the Agent Client Protocol over stdio. It isn't written yet.
 *
 * @packageDocumentation
 */

import "../guard/acp.js";

/** Will make a runtime for an ACP agent. Until then it throws. */
export function acp(): never {
  throw new Error("the ACP runtime is not in the TypeScript SDK yet");
}
