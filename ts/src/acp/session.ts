import { resolve } from "node:path";

import { errorText, hasCode, toError } from "../core/index.js";
import type { Log } from "../core/index.js";
import type { Ref, Session, Thread, Turn } from "../runtime/index.js";
import { Agent, ModeError } from "./agent.js";
import { refNames } from "./config.js";
import type { Place, Settings } from "./config.js";
import { eventTypes } from "./events.js";
import type { SessionInfo } from "./events.js";
import { renderInput } from "./input.js";
import { stopWait } from "./process.js";
import { Recorder } from "./record.js";
import { buildTranscript, catchUpPreface, seedPreface } from "./transcript.js";

/**
 * The instance of one thread. Its agent process can be replaced: one that died is started again
 * by the next turn.
 */
export class AcpSession implements Session {
  readonly #settings: Settings;
  readonly #thread: Thread & { refs: Record<string, Ref> }; // its refs are kept up to date
  readonly #place: Place & { asOf: number };
  readonly #log: Log;

  #agent: Agent | undefined; // none before the start and after pause and close
  #id = ""; // the agent's session, or empty if it needs a new one

  // What the first prompt to this process has to make up for.
  #path: SessionInfo["path"] | undefined; // the way the agent got its memory; none once that is stored
  #tried: string[] = [];
  #seed = true; // the session is empty
  #behind = 0; // if not 0, the session knows the log only up to here

  private constructor(settings: Settings, thread: Thread, place: Place & { asOf: number }) {
    this.#settings = settings;
    this.#thread = thread;
    this.#place = place;
    this.#log = settings.log.with({ thread: thread.id });
  }

  /** Starts the agent and restores its session, if the thread has one and the agent can. */
  static async open(settings: Settings, th: Thread, signal: AbortSignal): Promise<AcpSession> {
    const thread = { ...th, refs: { ...th.refs } };
    let place: Place;
    try {
      place = await settings.workspace.open(thread, signal);
    } catch (err) {
      throw new Error(`preparing the workspace: ${errorText(toError(err))}`, { cause: err });
    }
    if (!place?.dir) throw new Error("the workspace gave no directory");
    let asOf = place.asOf ?? 0;
    const behind = thread.refs[refNames.behind]?.value;
    if (behind && Number(behind) < asOf) asOf = Number(behind);
    const session = new AcpSession(settings, thread, { ...place, dir: resolve(place.dir), asOf });
    await session.#connect(signal);
    return session;
  }

  /**
   * Starts the agent and restores its session if there is one. It leaves #id empty if the thread
   * needs a new session.
   */
  async #connect(signal: AbortSignal): Promise<void> {
    await this.close();
    this.#id = "";
    this.#path = undefined;
    this.#tried = [];
    this.#seed = true;
    const { startTimeout } = this.#settings;
    let agent = await this.#launch(signal);
    const old = this.#ref(refNames.session);
    for (const path of ["resume", "load"] as const) {
      if (!old || !agent.can(path)) continue;
      if (path === "resume" && this.#ref(refNames.prompted) !== old) {
        this.#tried.push("resume: no prompt has ended in this session yet");
        continue;
      }
      try {
        const replayed = await agent.reopen(signal, startTimeout, path, old, this.#place.dir);
        this.#id = old;
        this.#path = path;
        this.#seed = path === "load" && replayed === 0;
        if (this.#seed) this.#tried.push("load: the agent's session is empty");
        break;
      } catch (err) {
        if (signal.aborted) {
          await agent.close();
          throw signal.reason;
        }
        // The session is there, and only its mode isn't the one of the Config. It stays the
        // thread's session: the turn fails, and the next one opens it again. Another way in
        // would lose what the agent knows.
        if (err instanceof ModeError) {
          await agent.close();
          throw err;
        }
        this.#log.info("the agent can't reopen its session", { path, session: old, error: err });
        this.#tried.push(`${path}: ${errorText(toError(err))}`);
        if (agent.dead) {
          await agent.close();
          agent = await this.#launch(signal);
        }
      }
    }
    this.#behind = this.#place.asOf;
    this.#agent = agent;
  }

  #launch(signal: AbortSignal): Promise<Agent> {
    return Agent.launch(signal, this.#settings, this.#place, this.#log);
  }

  #ref(name: string): string {
    return this.#thread.refs[name]?.value ?? "";
  }

  #setRef(name: string, value: string): void {
    this.#thread.refs[name] = { value, seq: 0 };
  }

  /**
   * Makes sure that there is an agent with a session, and stores which. It returns the agent and
   * what it must be told before the turn's input, or nothing.
   */
  async #ready(turn: Turn): Promise<{ agent: Agent; preface: string }> {
    if (!this.#agent || this.#agent.dead) {
      if (this.#agent) this.#log.info("the agent is gone, starting it again");
      await this.#connect(turn.signal);
    }
    const agent = this.#agent!;
    let preface = "";
    if (this.#seed) {
      const text = await this.#transcript(turn, 0);
      if (!this.#id) {
        this.#id = await agent.newSession(turn.signal, this.#settings.startTimeout, this.#place.dir);
        this.#path = "new";
      }
      if (text) {
        preface = seedPreface(text);
        this.#path = "seeded";
      }
    } else if (this.#behind > 0) {
      const text = await this.#transcript(turn, this.#behind);
      if (text) preface = catchUpPreface(text);
    }
    if (!this.#path) return { agent, preface };

    const info: SessionInfo = {
      path: this.#path,
      ...agent.info,
      ...(this.#tried.length > 0 && { tried: this.#tried }),
      ...(preface && { transcript_bytes: Buffer.byteLength(preface) }),
    };
    await turn.step("acp/session", "once", (step) => {
      step.emit(eventTypes.session, "", info);
      step.setRef(refNames.session, this.#id);
    });
    this.#setRef(refNames.session, this.#id);
    this.#path = undefined;
    return { agent, preface };
  }

  async #transcript(turn: Turn, after: number): Promise<string> {
    try {
      return await buildTranscript(turn.history(after), turn.id, this.#settings.transcriptLimit);
    } catch (err) {
      throw new Error(`reading the log: ${errorText(toError(err))}`, { cause: err });
    }
  }

  /** Sends the turn's input as one prompt and stores what the agent does. */
  async runTurn(turn: Turn): Promise<void> {
    const { agent, preface } = await this.#ready(turn);
    turn.signal.throwIfAborted();
    const blocks = [...(preface ? [preface] : []), ...turn.input.map(renderInput)];

    // work ends with the turn, and also when something can't be stored: the agent must not work on
    // without a record.
    const work = new AbortController();
    const end = () => work.abort(turn.signal.reason);
    turn.signal.addEventListener("abort", end);
    const arrivals = agent.prompt(blocks);
    let stopped = false;
    let answered = () => {};
    work.signal.addEventListener("abort", () => {
      stopped = true;
      answered = this.#stop(agent, work.signal.reason);
    });

    // Whether this may be the session's first prompt to end.
    const first = this.#ref(refNames.prompted) !== this.#id;
    const recorder = new Recorder(work.signal, turn, arrivals, first ? this.#id : "", this.#settings.settle);
    let failed: { error: unknown } | undefined;
    try {
      await recorder.run();
    } catch (error) {
      failed = { error };
      work.abort(error);
      await recorder.drain();
    } finally {
      answered();
      turn.signal.removeEventListener("abort", end);
      arrivals.close();
    }
    if (!recorder.done!.error) {
      // The agent has its memory now. After an error nobody knows, so the next turn gives it
      // again.
      this.#seed = false;
      this.#behind = 0;
      this.#place.asOf = 0;
      if (!failed) this.#setRef(refNames.prompted, this.#id);
    }
    if (failed) throw failed.error;
    if (stopped) throw work.signal.reason;
    recorder.conclude();
  }

  /**
   * Has the agent stop its prompt, and kills it if it takes too long. The returned function says
   * that the prompt has ended.
   */
  #stop(agent: Agent, cause: unknown): () => void {
    const grace = graceFor(cause, this.#settings.cancelTimeout);
    if (grace === 0) {
      agent.process.kill();
      return () => {};
    }
    const late = setTimeout(() => {
      this.#log.warn("the agent did not stop in time, killing it");
      agent.process.kill();
    }, grace);
    agent.cancel();
    return () => clearTimeout(late);
  }

  /** Stops the agent and lets the workspace save its files. */
  async pause(signal: AbortSignal): Promise<Record<string, string>> {
    await this.close();
    const saved = (await this.#settings.workspace.save?.(this.#thread, this.#place, signal)) ?? {};
    const behind = this.#place.asOf > 0 ? String(this.#place.asOf) : "";
    return behind === this.#ref(refNames.behind) ? saved : { [refNames.behind]: behind, ...saved };
  }

  /** Ends the agent. It takes a few seconds at most. */
  async close(): Promise<void> {
    const agent = this.#agent;
    this.#agent = undefined;
    await agent?.close();
  }
}

/** How long an agent may take to stop, given why it has to. */
function graceFor(cause: unknown, limit: number): number {
  if (hasCode(cause, "cancelled")) return limit;
  // The thread belongs to someone else.
  if (hasCode(cause, "lease_lost")) return 0;
  // The runner is stopping, and its other threads want to be paused too.
  return Math.min(limit, stopWait);
}
