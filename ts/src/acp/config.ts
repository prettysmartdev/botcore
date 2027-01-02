import { mkdir, rm } from "node:fs/promises";
import { basename, resolve } from "node:path";

import { BotcoreError } from "../core/index.js";
import type { Log, Logger } from "../core/index.js";
import type { Thread } from "../runtime/index.js";

/**
 * The refs the runtime keeps on a thread. Every other name is free for a {@link Workspace} to
 * use.
 */
export const refNames = {
  /** The id of the agent's session. */
  session: "acp.session",
  /** The id of the last session in which a prompt has ended. */
  prompted: "acp.prompted",
  /**
   * Set if the agent was paused before it could be told what it had missed (see
   * {@link Place.asOf}). It is the place in the log it knows up to.
   */
  behind: "acp.behind",
} as const;

/** Describes an agent. All times are in milliseconds. */
export interface Config {
  /** What threads refer to the runtime by. */
  name: string;
  /** Starts the agent, for example `["my-agent", "--acp"]`. It is not run through a shell. */
  command: string[];
  /**
   * The agent's environment. Without it, the agent gets the runner's own, including every
   * secret in it, such as the runner's token for botcore.
   */
  env?: NodeJS.ProcessEnv;
  /** Gives each thread its working directory. {@link Dir} is the simplest. */
  workspace: Workspace;
  /**
   * The id of the ACP authentication method to use. Leave it out for an agent that finds its
   * own login or key.
   */
  authMethod?: string;
  /**
   * The id of the ACP session mode that every session is set to when it is opened, before its
   * first prompt: a new one, and one that is resumed or loaded, as an agent can open it in another
   * mode than it had. If the agent doesn't offer the mode or doesn't set it, the turn fails and no
   * prompt is sent. Leave it out to keep the mode that the agent starts in.
   */
  mode?: string;
  /**
   * The most bytes of the thread's log that a new session starts with. The oldest part is left
   * out. The default is 100,000.
   */
  transcriptLimit?: number;
  /**
   * Bounds each request that sets up the agent or its session. The default is one minute.
   */
  startTimeout?: number;
  /**
   * How long a cancelled agent may take to stop its work. After that it is killed, and the next
   * turn restores it. The default is 10 seconds.
   */
  cancelTimeout?: number;
  /** Also gets what the agent writes to stderr. By default it writes to the runner's stderr. */
  logger?: Logger;
}

/**
 * Prepares the place where the agent of a thread works, and can keep what the agent leaves
 * there. The adapter doesn't know where an agent keeps its session, so only a workspace can make
 * the agent's own resume or load work on another machine: `save` copies the files to shared
 * storage and returns a ref to the copy, and `open` puts them back.
 */
export interface Workspace {
  /**
   * Prepares the thread's place before its agent starts. `thread.refs` has what `save` returned
   * before. There can be files from an earlier run on this machine. They are newer than the last
   * copy if only a crash came between, and older if the thread has been elsewhere since.
   */
  open(thread: Thread, signal: AbortSignal): Promise<Place> | Place;
  /**
   * Called before the runner lets go of an idle thread, after the agent has stopped. The refs it
   * returns are stored. Write a new object each time and never overwrite one that a ref points
   * to. It is not called after a crash.
   */
  save?(thread: Thread, place: Place, signal: AbortSignal): Promise<Record<string, string> | void> | Record<string, string> | void;
  /** Called after the thread was deleted, on any runner, and maybe more than once. */
  delete?(thread: Thread, signal: AbortSignal): Promise<void> | void;
}

/** Where the agent of one thread works. */
export interface Place {
  /** The agent's working directory. */
  dir: string;
  /**
   * Added to {@link Config.env}, for example a HOME for the thread, where the agent then keeps
   * its session.
   */
  env?: NodeJS.ProcessEnv;
  /**
   * The place in the thread's log that the agent's session files date from, if `open` restored
   * them from a copy: usually the `seq` of the ref that names the copy. The agent is told what
   * happened after it. Leave it out if the files are as the agent left them.
   */
  asOf?: number;
}

/** The error for a wrong configuration. */
export const invalid = (message: string) => new BotcoreError("invalid", `acp: ${message}`);

/**
 * A {@link Workspace} that gives each thread a directory of its own under root, on this machine
 * only. It is made when the thread is opened, and removed with everything in it when the thread
 * is deleted, if that notice reaches a runner on the same machine. It saves nothing.
 */
export class Dir implements Workspace {
  readonly root: string;

  constructor(root: string) {
    if (!root) throw invalid("Dir needs a root");
    this.root = root;
  }

  #path(thread: Thread): string {
    const { id } = thread;
    if (!id || id === "." || id === ".." || id.includes("\0") || basename(id) !== id || /[/\\:]/.test(id)) {
      throw new Error(`thread id ${JSON.stringify(id)} can't be a directory name`);
    }
    return resolve(this.root, id);
  }

  /** Makes the thread's directory if it isn't there. */
  async open(thread: Thread): Promise<Place> {
    const dir = this.#path(thread);
    await mkdir(dir, { recursive: true, mode: 0o700 });
    return { dir };
  }

  /** Removes the thread's directory. */
  async delete(thread: Thread): Promise<void> {
    await rm(this.#path(thread), { recursive: true, force: true });
  }
}

/** A {@link Config} with its defaults. */
export type Settings = Required<Omit<Config, "logger">> & {
  log: Log;
  /** How long an update may wait to be stored with others. */
  settle: number;
};
