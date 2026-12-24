import { spawn } from "node:child_process";
import type { ChildProcess, ChildProcessByStdio } from "node:child_process";
import type { Socket } from "node:net";
import type { Readable, Writable } from "node:stream";

import { toError } from "../core/index.js";
import type { Logger } from "../core/index.js";

/**
 * How long the agent gets to end by itself, first after its input was closed and then after it
 * was asked to.
 */
export const stopWait = 2_000;
// How long the output of an agent that ended is still read. Something the agent started may hold
// it open.
const drainWait = 500;
// Cuts a line of the agent's stderr.
const maxLogLine = 4 << 10;

const grouped = process.platform !== "win32";

/** A running agent and everything it started, where the system can group them. */
export class AgentProcess {
  readonly stdout: Readable;
  readonly pid: number;
  /** Its input is closed or broken. */
  broken = false;
  /** The process has ended. */
  ended = false;

  readonly #child: ChildProcessByStdio<Writable, Readable, Readable>;
  readonly #exited: Promise<void>;
  #outcome = "";

  private constructor(child: ChildProcessByStdio<Writable, Readable, Readable>, log: Logger) {
    this.#child = child;
    this.pid = child.pid!;
    this.stdout = child.stdout;
    child.stdin.on("error", () => this.#breakOff());
    logLines(child.stderr, log);
    const unguard = guard(this.pid, log);
    this.#exited = new Promise((resolve) => {
      child.once("exit", (code, signal) => {
        this.#outcome = signal ? `signal: ${signals[signal] ?? signal}` : `exit status ${code}`;
        // What the agent started must not carry on without it.
        this.kill();
        this.ended = true;
        unguard();
        setTimeout(() => {
          child.stdout.destroy();
          child.stderr.destroy();
        }, drainWait).unref();
        resolve();
      });
    });
  }

  static async start(command: string[], env: NodeJS.ProcessEnv, dir: string, log: Logger): Promise<AgentProcess> {
    const [program = "", ...args] = command;
    // A group of its own, so that a signal reaches everything the agent started.
    const child = spawn(program, args, { cwd: dir, env, stdio: ["pipe", "pipe", "pipe"], detached: grouped, windowsHide: true });
    // Without a pid there is no process, and an error follows. If there is one, it is guarded
    // before anything else can happen.
    if (child.pid !== undefined) {
      const started = new AgentProcess(child, log);
      child.on("error", (err) => log.debug("signalling the agent failed", { error: err }));
      return started;
    }
    throw await new Promise<Error>((resolve) => child.once("error", resolve));
  }

  /**
   * Sends to the agent's input. An agent that can't be written to is of no use any more, so a
   * failure ends it.
   */
  write(text: string): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#child.stdin.write(text, (err) => {
        if (!err) return resolve();
        this.#breakOff();
        reject(toError(err));
      });
    });
  }

  #breakOff(): void {
    this.broken = true;
    this.kill();
  }

  kill(): void {
    this.#signal("SIGKILL");
  }

  #signal(signal: NodeJS.Signals): void {
    if (this.ended) return; // its id may belong to something else by now
    if (!grouped) return void this.#child.kill(signal);
    try {
      process.kill(-this.pid, signal);
    } catch {
      // There is nothing left to signal.
    }
  }

  /** Ends the process, gently first. It returns in a bounded time. */
  async close(): Promise<void> {
    this.#child.stdin.end();
    for (const signal of ["SIGTERM", "SIGKILL"] as const) {
      if (await this.#exits()) return;
      this.#signal(signal);
    }
    await this.#exits();
  }

  /** Reports whether the process ends within {@link stopWait}. */
  async #exits(): Promise<boolean> {
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([this.#exited, new Promise((resolve) => (timer = setTimeout(resolve, stopWait)))]);
    clearTimeout(timer);
    return this.ended;
  }

  /** Says how the process ended. */
  async state(): Promise<string> {
    return (await this.#exits()) ? this.#outcome : "it closed its output but still runs";
  }
}

// The names of the signals that end programs, as the Go SDK has them.
const signals: Partial<Record<NodeJS.Signals, string>> = {
  SIGHUP: "hangup",
  SIGINT: "interrupt",
  SIGQUIT: "quit",
  SIGILL: "illegal instruction",
  SIGTRAP: "trace/breakpoint trap",
  SIGABRT: "aborted",
  SIGBUS: "bus error",
  SIGFPE: "floating point exception",
  SIGKILL: "killed",
  SIGUSR1: "user defined signal 1",
  SIGSEGV: "segmentation fault",
  SIGUSR2: "user defined signal 2",
  SIGPIPE: "broken pipe",
  SIGALRM: "alarm clock",
  SIGTERM: "terminated",
};

/**
 * Has the group of an agent killed if this process dies, however it dies: the agent's thread may
 * soon belong to another runner. Node can't ask the system for that, so a shell waits for the end
 * of a pipe that only this process holds open. The returned function calls it off.
 */
function guard(pid: number, log: Logger): () => void {
  if (!grouped) return () => {};
  const script = 'read -r line; kill -s KILL -- "-$1"';
  const shell: ChildProcess = spawn("/bin/sh", ["-c", script, "sh", String(pid)], {
    cwd: "/",
    env: {},
    stdio: ["pipe", "ignore", "ignore"],
    detached: true, // so that it outlives a signal to the runner's group
  });
  shell.on("error", (err) => log.warn("nothing will stop the agent if the runner is killed", { error: err }));
  shell.stdin?.on("error", () => {});
  shell.unref();
  (shell.stdin as Socket | null)?.unref();
  return () => void shell.kill("SIGKILL");
}

/** Logs what the agent writes to stderr, line by line. */
function logLines(stderr: Readable, log: Logger): void {
  let rest = "";
  const write = (line: string) => {
    line = line.trim();
    if (line) log.info("agent stderr", { line: line.length > maxLogLine ? `${line.slice(0, maxLogLine)}...` : line });
  };
  stderr.setEncoding("utf8");
  stderr.on("data", (text: string) => {
    const lines = (rest + text).split("\n");
    rest = lines.pop()!;
    lines.forEach(write);
    if (rest.length >= maxLogLine) {
      write(rest);
      rest = "";
    }
  });
  stderr.on("error", () => {});
  stderr.on("close", () => write(rest));
}
