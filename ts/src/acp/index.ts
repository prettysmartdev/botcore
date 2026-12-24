/**
 * Runs any agent that speaks the Agent Client Protocol (agentclientprotocol.com, version 1) over
 * stdio as a botcore runtime. The runner is the ACP client: it starts the agent as a child process
 * and sends each turn as one prompt.
 *
 * ```ts
 * const agent = acp({ name: "coder", command: ["my-agent", "--acp"], workspace: new Dir("/work") });
 * await run({ url: "http://localhost:8080", token: "dev", runtimes: [agent] });
 * ```
 *
 * **What it promises.** An ACP agent runs its own tools and keeps its own session, so botcore can't
 * carry on in the middle of its work. The promise is "the next turn works", not "this turn
 * survives": a turn that loses its runner or its agent fails, and its prompt is never sent again.
 * The next turn starts an agent and gives it its memory back.
 *
 * **Restoring.** These are tried in order, and the event `acp.session` says which one it was:
 *
 * 1. The agent's own resume, if it offers one and the thread has a session.
 * 2. The agent's own load, under the same conditions. What the agent replays while it loads is in
 *    the log already and isn't stored again. If it replays no conversation at all, the session is
 *    empty and gets the transcript, as below.
 * 3. A new session that starts with a transcript of the thread's log.
 *
 * Resume is skipped for a session in which no prompt has ended yet, because nothing shows that the
 * agent stored anything of it.
 *
 * The first two work only where the agent's own session files are. Those stay on the machine, and
 * mostly outside the working directory, unless a {@link Workspace} brings them along. With the
 * ready-made {@link Dir}, a thread that moves to another machine always starts from the transcript.
 *
 * **What an agent is offered.** The client offers neither its file system nor terminals: the agent
 * has its own access to the thread's directory, and requests for either are refused as unsupported.
 * A request for permission becomes a question to the thread's clients. Input that arrives during a
 * turn waits for the next one. What an agent sends while it has no prompt to answer isn't stored.
 *
 * **If the runner dies.** The agent must not work on, because its thread soon belongs to another
 * runner. Next to each agent runs a small `/bin/sh` that kills the agent, and what it started, as
 * soon as the runner is gone. Without a `/bin/sh`, or on Windows, nothing does that.
 *
 * @packageDocumentation
 */

import "../guard/acp.js";

export { Dir, refNames } from "./config.js";
export type { Config, Place, Workspace } from "./config.js";
export { eventTypes, extensionPrefix } from "./events.js";
export type {
  Mode,
  Permission,
  PermissionAnswer,
  PermissionOption,
  Plan,
  PlanEntry,
  Result,
  SessionInfo,
  Stop,
  Text,
  ToolCall,
  Usage,
} from "./events.js";
export { acp } from "./runtime.js";
export { transcript } from "./transcript.js";
