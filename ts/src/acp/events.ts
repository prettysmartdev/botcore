// The types of the events the runtime writes, and their data. Together with botcore's own
// "turn.started" and "step.text" they are enough to rebuild the conversation.

/** The types of the events the runtime writes, besides those that start with {@link extensionPrefix}. */
export const eventTypes = {
  /**
   * Says that the turn runs in a new agent process, and how the agent got its memory. Its data
   * is a {@link SessionInfo}, without the session's id: that is in the ref `acp.session`, which
   * subscribers don't get.
   */
  session: "acp.session",
  /**
   * A finished message of the agent. Its data is a {@link Text}, and its id is the agent's id
   * for the message, if it gave one. While the message is written, its text is in "step.text"
   * events of the same step.
   */
  message: "message",
  /**
   * A piece of the agent's thinking. Its data is a {@link Text}. A long thought is cut into
   * several events, about one a second.
   */
  thinking: "thinking",
  /**
   * Reports a tool the agent runs. Its data is a {@link ToolCall}, and its id is the call's.
   * Later events with the same id hold only the fields that changed.
   */
  toolCall: "tool_call",
  /** The agent's plan. Its data is a {@link Plan}, which replaces the one before. */
  plan: "plan",
  /** Says how full the agent's context is. Its data is a {@link Usage}. */
  usage: "usage",
  /**
   * Says that the agent changed its mode. Its data is a {@link Mode}. This is lossy: the modes
   * there are aren't stored, and a new session starts in the agent's default one.
   */
  mode: "mode",
  /** How the agent answered the prompt. Its data is a {@link Stop}. */
  stop: "acp.stop",
} as const;

/**
 * Starts the type of every other update from the agent. The rest of the type is ACP's name
 * for it, and the data is ACP's own JSON.
 */
export const extensionPrefix = "x.acp.";

/** The data of an `acp.session` event. */
export interface SessionInfo {
  /**
   * The way the agent got its memory.
   *
   * - `new`: a new session, and nothing to remember.
   * - `resume`: the agent resumed its own session.
   * - `load`: the agent loaded its own session.
   * - `seeded`: a session that starts with the transcript.
   */
  path: "new" | "resume" | "load" | "seeded";
  /** What the agent calls itself. */
  agent?: string;
  version?: string;
  /** Why the ways before `path` didn't work. */
  tried?: string[];
  /** How much of the log the agent was given. */
  transcript_bytes?: number;
}

/** The data of a `message` and of a `thinking` event. */
export interface Text {
  text: string;
}

/** The data of a `tool_call` event. Only `id` is always set. */
export interface ToolCall {
  id: string;
  name?: string;
  title?: string;
  kind?: string;
  /** pending, in_progress, completed or failed. */
  status?: string;
  input?: unknown;
  output?: unknown;
  /** A list in ACP's own JSON. */
  content?: unknown;
  /** A list in ACP's own JSON. */
  locations?: unknown;
}

/** The data of a `plan` event. */
export interface Plan {
  entries: PlanEntry[];
}

/** One item of a {@link Plan}. */
export interface PlanEntry {
  content: string;
  priority?: string;
  status?: string;
}

/** The data of a `usage` event. */
export interface Usage {
  /** Tokens in the agent's context. */
  used: number;
  /** How many tokens fit. */
  size: number;
  /** What the session has cost so far, in ACP's own JSON. */
  cost?: unknown;
}

/** The data of a `mode` event. */
export interface Mode {
  id: string;
}

/** The data of an `acp.stop` event. */
export interface Stop {
  /**
   * ACP's stop reason, such as end_turn, max_tokens or refusal. It is left out if the prompt
   * failed, and then `error` is set.
   */
  reason?: string;
  error?: string;
  /** The tokens the prompt used, in ACP's own JSON. */
  usage?: unknown;
}

/**
 * The data of the question that a request for permission becomes. The answer is a
 * {@link PermissionAnswer}.
 */
export interface Permission {
  kind: "permission";
  tool_call: ToolCall;
  options: PermissionOption[];
}

/** One way to answer a {@link Permission}. */
export interface PermissionOption {
  id: string;
  name: string;
  /** allow_once, allow_always, reject_once or reject_always. */
  kind: string;
}

/** How a client answers a {@link Permission}. */
export interface PermissionAnswer {
  /** The id of the option chosen. */
  option: string;
}

/** The result of a turn, and so what a parent thread gets. */
export interface Result {
  /** The agent's last message. */
  text: string;
  /** ACP's stop reason. */
  stop_reason: string;
}

/** Returns the call with the fields that a later report on it has. */
export function mergeToolCall(call: ToolCall, later: ToolCall): ToolCall {
  const out: ToolCall = { id: call.id };
  for (const f of ["name", "title", "kind", "status"] as const) {
    const value = later[f] || call[f];
    if (value) out[f] = value;
  }
  for (const f of ["input", "output", "content", "locations"] as const) {
    const value = later[f] !== undefined ? later[f] : call[f];
    if (value !== undefined) out[f] = value;
  }
  return out;
}
