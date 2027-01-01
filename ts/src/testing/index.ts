/**
 * Gives the tests of a program a real botcore: the `botcore` binary, with an empty database in a
 * temporary directory, on a free port of this machine.
 *
 * ```ts
 * const botcore = await startBotcore();
 * after(() => botcore.stop());
 * const client = new Client({ url: botcore.url, token: botcore.token });
 * ```
 *
 * The binary comes from the package `@botcore/cli`, which a project adds as a dev dependency. It
 * is started as `botcore dev`. As with `botcore serve`, a lease lasts 30 seconds, so the turn of a
 * runner that was killed waits for up to that long. One that is stopped gives its turn up at once.
 * A test that kills runners sets a shorter one: `startBotcore({ env: { BOTCORE_LEASE_TTL: "4s" } })`.
 *
 * If the test process ends without `stop`, however that comes, botcore stops too. Only its directory
 * can stay behind in the system's temporary one, if the process was killed by a signal.
 *
 * To test a runtime alone, without a botcore, there is `@botcore/sdk/runtimetest`.
 *
 * @packageDocumentation
 */

import "../guard/testing.js";

import { execFile, spawn, spawnSync } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomInt } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";

/** Changes the defaults, which are fine for most tests. */
export interface StartOptions {
  /**
   * The path of the binary, or of a script for Node that starts it. By default it is the one of
   * `@botcore/cli` in the project that the test runs in, else `botcore` on the PATH.
   */
  binary?: string;
  /**
   * How long the start may take, in milliseconds. The default is a minute, because `@botcore/cli`
   * may have to fetch the binary first.
   */
  timeout?: number;
  /**
   * Settings of botcore by the names of their environment variables, such as
   * `{ BOTCORE_LEASE_TTL: "4s" }`. Those that this process has are not passed on. The database, the
   * address, TLS and the token are the helper's own and can't be set.
   */
  env?: Record<string, string>;
  /** Gets what botcore logs, as it comes. By default that is only in the error of a failed start. */
  log?: (text: string) => void;
}

const windows = process.platform === "win32";

// How long botcore has to stop before it is killed. It seldom takes more than 7 seconds.
const patience = 15_000;

// What only a program that hangs, or that left another one behind, can make it wait for.
const lastPatience = 2_000;

/** Starts a botcore with an empty database. Call its `stop` when the tests are done. */
export async function startBotcore(options: StartOptions = {}): Promise<Botcore> {
  const env = environment(options.env);
  const deadline = performance.now() + (options.timeout ?? 60_000);
  const command = await find(options.binary, deadline);
  for (;;) {
    const port = await freePort();
    const run = new Run(command, port, env, options.log);
    try {
      const { url, token } = await run.ready(deadline);
      let stopping: Promise<void> | undefined;
      const stop = () => (stopping ??= stopRun(run));
      return { url, token, stop, [Symbol.asyncDispose]: stop };
    } catch (err) {
      await run.end();
      // Somebody else can take the port before botcore does. Then another one may do.
      if (run.timedOut || performance.now() > deadline || (await isFree(port))) throw err;
    }
  }
}

/** A botcore that runs until it is stopped. */
export interface Botcore extends AsyncDisposable {
  /** For the `url` of a runner and a client. */
  readonly url: string;
  /** An admin token. */
  readonly token: string;
  /**
   * Stops botcore and removes its database. It fails if botcore had ended by itself. Stop the
   * runners first: they try to reach botcore until they are stopped.
   */
  stop(): Promise<void>;
}

async function stopRun(run: Run): Promise<void> {
  const before = run.ended;
  await run.end();
  if (before) throw new Error(`botcore ended by itself, with ${before}${run.said()}`);
}

/** One `botcore dev` and its directory. */
class Run {
  readonly #dir = mkdtempSync(join(tmpdir(), "botcore-test-"));
  readonly #process: ChildProcess;
  /** The process ended. */
  readonly #exited: Promise<void>;
  /** Everything that it wrote has come, and nothing that it started holds its output. */
  readonly #closed: Promise<true>;
  readonly #atExit: () => void;
  #output = "";
  #serving = false;
  /** How the process ended, once it has. */
  ended: string | undefined;
  timedOut = false;

  constructor([program, ...args]: Command, port: number, env: NodeJS.ProcessEnv, log?: (text: string) => void) {
    try {
      this.#process = spawn(program, [...args, "dev", "--no-tui", "--json", "--stop-with-stdin", "--dir", this.#dir, "--port", String(port)], {
        env,
        // Nothing is written to stdin. It closes when this process ends, even if that is killed, and
        // botcore stops then.
        stdio: ["pipe", "pipe", "pipe"],
        windowsHide: true,
        // A process group of its own, for #kill. On Windows this would open a window.
        detached: !windows,
      });
    } catch (err) {
      this.#remove();
      throw err;
    }
    this.#process.stdin!.on("error", () => {}); // it ended first
    for (const out of [this.#process.stdout!, this.#process.stderr!]) {
      out.setEncoding("utf8");
      out.on("data", (text: string) => {
        this.#output += text;
        // The line that every botcore logs once it has its port.
        this.#serving ||= this.#output.includes("botcore is serving");
        if (this.#output.length > 100_000) this.#output = this.#output.slice(-50_000);
        log?.(text);
      });
    }
    this.#closed = new Promise((resolve) => this.#process.once("close", () => resolve(true)));
    this.#exited = new Promise((resolve) => {
      this.#process.on("error", (err) => {
        if (this.#process.pid !== undefined) return; // it runs
        this.ended = `the error "${err.message}"`;
        resolve();
      });
      this.#process.once("exit", (code, signal) => {
        // What it left behind ends now, while its process id can't be somebody else's yet.
        this.#kill();
        this.ended = signal ? `the signal ${signal}` : `the exit code ${code}`;
        resolve();
      });
    });
    // A test that forgets to stop botcore neither hangs nor leaves it behind.
    this.#hold(false);
    this.#atExit = () => {
      this.#kill();
      this.#remove();
    };
    process.once("exit", this.#atExit);
  }

  /** Waits until botcore serves, and returns how to reach it. */
  async ready(deadline: number): Promise<{ url: string; token: string }> {
    for (;;) {
      if (this.ended) await within(this.#closed, lastPatience);
      if (this.ended) throw new Error(`botcore did not start: it ended with ${this.ended}${this.said()}`);
      const found = this.#serving ? this.#address() : undefined;
      if (found) return found;
      if (performance.now() > deadline) {
        this.timedOut = true;
        throw new Error(`botcore did not start in time${this.said()}`);
      }
      await sleep(20);
    }
  }

  /** Reads what botcore wrote for the programs that use it. */
  #address(): { url: string; token: string } | undefined {
    const file = join(this.#dir, "dev.env");
    if (!existsSync(file)) return undefined;
    const lines = readFileSync(file, "utf8").split(/\r?\n/);
    const value = (name: string) => lines.find((line) => line.startsWith(`${name}=`))?.slice(name.length + 1).trim();
    const [url, token] = [value("BOTCORE_URL"), value("BOTCORE_TOKEN")];
    return url && token ? { url, token } : undefined;
  }

  /** Stops the process if it still runs, and removes the directory. */
  async end(): Promise<void> {
    this.#hold(true);
    this.#process.stdin!.end();
    await within(this.#exited, patience);
    if (!(await within(this.#closed, this.ended ? lastPatience : 0))) {
      this.#kill();
      await within(this.#closed, lastPatience);
      // Whatever still has the other ends doesn't keep this process from ending.
      for (const pipe of this.#process.stdio) pipe?.destroy();
      this.#process.unref();
    }
    process.off("exit", this.#atExit);
    this.#remove();
  }

  /**
   * Kills the process and what it started. Once it has ended, this does nothing: the system can
   * have given its id to a process of somebody else.
   */
  #kill(): void {
    const { pid } = this.#process;
    if (pid === undefined || this.ended) return;
    if (windows) {
      if (this.#process.exitCode !== null || this.#process.signalCode !== null) return; // taskkill needs it to find the others
      spawnSync("taskkill", ["/T", "/F", "/PID", String(pid)], { windowsHide: true });
      return;
    }
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      // All of it is gone.
    }
  }

  /** The end of what botcore wrote, for an error. */
  said(): string {
    return this.#output ? `\n${this.#output.slice(-5000).trimEnd()}` : "";
  }

  #remove(): void {
    // On Windows, a file can stay locked for a moment after its process has ended.
    rmSync(this.#dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  }

  /** Whether the process keeps this one from ending. */
  #hold(on: boolean): void {
    for (const it of [this.#process, ...this.#process.stdio] as { ref?(): void; unref?(): void }[]) {
      if (on) it.ref?.();
      else it.unref?.();
    }
  }
}

/** Waits for something, but not longer than that. Returns undefined if it was too long. */
async function within<T>(what: Promise<T>, time: number): Promise<T | undefined> {
  const over = new AbortController();
  try {
    return await Promise.race([what, sleep(time, undefined, { signal: over.signal }).catch(() => undefined)]);
  } finally {
    over.abort();
  }
}

/** A program and its first arguments. */
type Command = [string, ...string[]];

/** Finds what to start. */
async function find(binary: string | undefined, deadline: number): Promise<Command> {
  if (binary !== undefined) {
    if (/[\\/]/.test(binary) && !existsSync(binary)) throw new Error(`there is no ${resolve(binary)}`);
    return /\.[cm]?js$/.test(binary) ? [process.execPath, binary] : [binary];
  }
  // Not the file in node_modules/.bin: on Windows that is a script for a shell.
  const project = createRequire(join(process.cwd(), "package.json"));
  let manifest: string | undefined;
  try {
    manifest = project.resolve("@botcore/cli/package.json");
  } catch {
    // The project doesn't have it.
  }
  if (manifest) {
    // The binary itself and not the launcher, which would be one more process between it and this one.
    const timeout = Math.max(1, Math.ceil(deadline - performance.now()));
    try {
      const { stdout } = await promisify(execFile)(process.execPath, [join(dirname(manifest), "lib", "path.js")], { timeout, windowsHide: true });
      return [stdout.replace(/\r?\n$/, "")];
    } catch (err) {
      const { killed, stderr, message } = err as Error & { killed?: boolean; stderr?: string };
      throw new Error(`@botcore/cli has no botcore to start${killed ? " yet: fetching it took too long" : ""}\n${stderr?.trimEnd() || message}`);
    }
  }
  const name = windows ? "botcore.exe" : "botcore";
  const path = (process.env.PATH ?? "").split(windows ? ";" : ":");
  const found = path.map((dir) => join(dir, name)).find((file) => existsSync(file));
  if (found) return [found];
  throw new Error("there is no botcore to start: run `npm install --save-dev @botcore/cli`, or give the path of one as `binary`");
}

// What the helper decides itself. `botcore dev` would pass over these with a warning.
const fixed = ["BOTCORE_DATABASE_URL", "BOTCORE_LISTEN", "BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY", "BOTCORE_TOKEN", "BOTCORE_INSTALLATION_KEY", "BOTCORE_INSTALLATION_KEY_FILE"];

/** This process's environment without settings for some other botcore, and with these. */
function environment(settings: Record<string, string> = {}): NodeJS.ProcessEnv {
  for (const name of Object.keys(settings)) {
    if (!name.startsWith("BOTCORE_")) throw new Error(`startBotcore: env has ${name}, but takes only settings of botcore, whose names start with BOTCORE_`);
    if (fixed.includes(name.toUpperCase())) throw new Error(`startBotcore: env can't set ${name}, which the helper chooses itself. The result has the url and the token`);
  }
  const own = Object.entries(process.env).filter(([name]) => !/^BOTCORE_(?!TEST_)/i.test(name));
  return { ...Object.fromEntries(own), ...settings };
}

/**
 * A port that nobody listens on. It is not from the range that systems give out by themselves,
 * where another connection could take it before botcore does.
 */
async function freePort(): Promise<number> {
  for (let tries = 0; tries < 100; tries++) {
    const port = 10_000 + randomInt(22_000);
    if (await isFree(port)) return port;
  }
  throw new Error("found no port that is free");
}

function isFree(port: number): Promise<boolean> {
  const probe = createServer();
  return new Promise((resolve) => {
    probe.once("error", () => resolve(false));
    probe.listen(port, "127.0.0.1", () => probe.close(() => resolve(true)));
  });
}
