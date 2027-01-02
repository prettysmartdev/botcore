import { defaultLogger, Log } from "../core/index.js";
import type { Runtime } from "../runtime/index.js";
import { invalid } from "./config.js";
import type { Config, Settings } from "./config.js";
import { AcpSession } from "./session.js";

/**
 * Makes a runtime that runs an ACP agent. It starts nothing yet, and throws if the
 * configuration is wrong. It declares no capabilities: the agent keeps its state to itself, so a
 * turn can't be repeated, steered or parked.
 *
 * ```ts
 * const agent = acp({ name: "coder", command: ["my-agent", "--acp"], workspace: new Dir("/work") });
 * await run({ url, token, runtimes: [agent] });
 * ```
 */
export function acp(config: Config): Runtime {
  return makeRuntime(config, 1_000);
}

/** {@link acp}, for tests that can't wait as long as it does. */
export function makeRuntime(config: Config, settle: number): Runtime {
  const {
    name, command, workspace, env = process.env, authMethod = "", mode = "",
    transcriptLimit = 100_000, startTimeout = 60_000, cancelTimeout = 10_000, logger = defaultLogger,
  } = config;
  if (!name) throw invalid("the runtime needs a name");
  if (!command?.[0]) throw invalid("the runtime needs a command");
  if (!workspace) throw invalid("the runtime needs a workspace, such as a Dir");
  // A timer can't be longer.
  for (const n of [transcriptLimit, startTimeout, cancelTimeout]) {
    if (!(n >= 0 && n < 2 ** 31)) throw invalid("a limit or timeout is negative or too big");
  }
  const settings: Settings = {
    name, command: [...command], workspace, env, authMethod, mode, transcriptLimit, startTimeout, cancelTimeout, settle,
    log: new Log(logger, { runtime: name }),
  };
  return {
    name,
    capabilities: {},
    // Everything that needs the log waits for the first turn.
    open: (thread, signal) => AcpSession.open(settings, thread, signal),
    deleted: (thread, signal) => workspace.delete?.(thread, signal),
  };
}
