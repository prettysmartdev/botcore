// A real botcore on a real database, for the tests that need one. They need
// BOTCORE_TEST_DATABASE_URL and bin/botcore, which `make build` makes.

import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { createClient } from "@connectrpc/connect";
import type { Client } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-node";
import pg from "pg";

import { ClientService, SubmitMode } from "../gen/botcore/v1/client_pb.js";
import type { Event } from "../gen/botcore/v1/common_pb.js";

const database = process.env.BOTCORE_TEST_DATABASE_URL;
/** Set where a test must not skip because something it needs is missing. */
export const required = process.env.BOTCORE_TEST_REQUIRE_DB === "1";
/** What to give a suite as its `skip`. */
export const skip = !database && !required && "BOTCORE_TEST_DATABASE_URL is not set";

/** Where a file of the repository is, for example "bin/botcore". */
export const inRepository = (path: string) => fileURLToPath(new URL(`../../../${path}`, import.meta.url));
export const bin = process.env.BOTCORE_TEST_BIN ?? inRepository("bin/botcore");

export const text = (b: Uint8Array) => new TextDecoder().decode(b);
export const user = (input: string) => [{ role: "user", text: input }];

/** Listens on a free port, and returns where. */
export async function listen(server: net.Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as net.AddressInfo).port}`;
}

/**
 * Passes connections on to a botcore that can come and go. The system can give the port of a server
 * that is down to somebody else, and Node can't keep one without listening on it. This one listens
 * until the end, and breaks each connection while botcore is away.
 */
class Relay {
  readonly #server = net.createServer((near) => {
    if (!this.target) return void near.destroy();
    const { hostname, port } = new URL(this.target);
    const far = net.connect(Number(port), hostname);
    for (const [from, to] of [[near, far], [far, near]] as const) {
      from.on("error", () => to.destroy()).once("close", () => to.destroy()).pipe(to);
    }
  });
  /** Where botcore is, if it is there. */
  target: string | undefined;

  start(): Promise<string> {
    return listen(this.#server);
  }

  stop(): void {
    this.#server.close();
  }
}

export interface StartOptions {
  /** Where botcore listens. By default the system chooses a free port. */
  address?: string;
  /** Whether the test calls restart(). */
  restarts?: boolean;
}

/** Waits until a program has ended, and returns its exit code. */
export async function ended(p: ChildProcess): Promise<number | null> {
  if (p.exitCode === null && p.signalCode === null) await new Promise((resolve) => p.once("exit", resolve));
  return p.exitCode;
}

/** The programs of all Worlds that run. */
const running = new Set<ChildProcess>();
let watching = false;

/**
 * Has SIGINT and SIGTERM kill the programs, and then end this process as they would have. botcore
 * doesn't see that its test is gone. testkit does the same.
 */
function killOnSignal(): void {
  if (watching) return;
  watching = true;
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, () => {
      for (const p of running) p.kill("SIGKILL");
      process.removeAllListeners(signal);
      process.kill(process.pid, signal);
    });
  }
}

/** One botcore with a database of its own, and the programs that work with it. */
export class World {
  /** Is part of every name that others on the database could also use. */
  readonly id = randomBytes(6).toString("hex");
  /** The token of an administrator. No other deployment knows it, so a runner that another run left behind gets nothing here. */
  readonly token = `e2e-${randomBytes(32).toString("hex")}`;
  /** What the programs wrote. */
  readonly logs: string[] = [];
  readonly db = new pg.Client(database);
  url = "";
  api!: Client<typeof ClientService>;

  readonly #schema = `ts_${this.id}`;
  readonly #programs = new Set<ChildProcess>();
  #connected = false;
  #dir: string | undefined;
  #botcore!: ChildProcess;
  #relay: Relay | undefined;

  /** The settings that botcore runs with. */
  env: Record<string, string> = {};

  /** On sqlite, there is no `db`. */
  constructor(readonly database: "postgres" | "sqlite" = "postgres") {}

  async start({ address = "127.0.0.1:0", restarts = false }: StartOptions = {}): Promise<void> {
    assert.ok(existsSync(bin), `${bin} is not there; run make build`);
    const key = (await promisify(execFile)(bin, ["key", "create"])).stdout.trim();
    this.env = {
      BOTCORE_DATABASE_URL: this.database === "sqlite" ? this.#sqlite() : await this.#postgres(),
      BOTCORE_INSTALLATION_KEY: key,
      BOTCORE_TOKEN: this.token,
    };

    assert.equal(await ended(this.program(bin, ["migrate"], this.env)), 0, this.logs.join(""));
    this.url = await this.#serve(address);
    if (restarts) {
      this.#relay = new Relay();
      this.#relay.target = this.url;
      this.url = await this.#relay.start();
    }
    const transport = createConnectTransport({
      baseUrl: this.url,
      httpVersion: "1.1",
      interceptors: [
        (next) => (req) => {
          req.header.set("Authorization", `Bearer ${this.token}`);
          req.header.set("Botcore-Protocol-Version", "2");
          return next(req);
        },
      ],
    });
    this.api = createClient(ClientService, transport);
    await this.until("botcore", () => this.thread("nobody").then(() => true, () => undefined));
  }

  /**
   * Starts botcore, waits until it says that it serves, and returns where. That somebody answers at
   * an address is not enough: it could be the botcore of another World, which takes the same calls
   * and has another database.
   */
  async #serve(address: string): Promise<string> {
    const p = (this.#botcore = this.program(bin, ["serve", "--listen", address, "--lease-ttl", "5s", "--sweep-interval", "100ms"], this.env));
    let said = "";
    for (const out of [p.stdout!, p.stderr!]) out.on("data", (b: Buffer) => (said += b.toString()));
    let closed = false;
    p.once("close", () => (closed = true));
    const serving = /botcore is serving.*\blisten=(\S+).*\n/;
    await this.until("botcore to serve", () => serving.test(said) || closed || undefined);
    const at = serving.exec(said)?.[1];
    assert.ok(at, `botcore ended instead of serving at ${address}: ${said}`);
    return `http://${at}`;
  }

  #sqlite(): string {
    this.#dir = mkdtempSync(join(tmpdir(), "botcore-ts-"));
    return `sqlite:${this.#dir}/botcore.db`;
  }

  async #postgres(): Promise<string> {
    assert.ok(database, "BOTCORE_TEST_DATABASE_URL is not set");
    await this.db.connect();
    this.#connected = true;
    await this.db.query(`CREATE SCHEMA ${this.#schema}`);
    await this.db.query(`SET search_path TO ${this.#schema}`);
    const own = new URL(database);
    own.searchParams.set("search_path", this.#schema);
    return own.href;
  }

  /** Kills botcore the way a crash does, and starts it again. Clients find it where it was. */
  async restart(): Promise<void> {
    assert.ok(this.#relay, "start was not told that botcore restarts");
    this.#relay.target = undefined;
    await this.kill(this.#botcore, "SIGKILL");
    this.#relay.target = await this.#serve("127.0.0.1:0");
  }

  async stop(): Promise<void> {
    for (const p of [...this.#programs].reverse()) await this.kill(p, "SIGKILL");
    this.#relay?.stop();
    if (this.#dir) rmSync(this.#dir, { recursive: true, force: true });
    if (!this.#connected) return;
    await this.db.query(`DROP SCHEMA IF EXISTS ${this.#schema} CASCADE`);
    await this.db.end();
  }

  /**
   * Starts a program, which is killed at the end if it still runs, or when a signal ends this
   * process. Nothing is written to its stdin. That ends with this process, also if it is killed, and
   * a runner ends then: see orphan.ts.
   */
  program(path: string, args: string[], env: Record<string, string>): ChildProcess {
    killOnSignal();
    const p = spawn(path, args, { env: { ...process.env, EXAMPLE_END_WITH_STDIN: "1", ...env }, stdio: "pipe" });
    p.stdout.on("data", (b: Buffer) => this.logs.push(b.toString()));
    p.stderr.on("data", (b: Buffer) => this.logs.push(b.toString()));
    p.once("exit", () => (this.#programs.delete(p), running.delete(p)));
    this.#programs.add(p);
    running.add(p);
    return p;
  }

  /** Runs a file next to this one in a process of its own. */
  script(file: string, env: Record<string, string>): ChildProcess {
    return this.program(process.execPath, ["--enable-source-maps", fileURLToPath(new URL(file, import.meta.url))], env);
  }

  async kill(p: ChildProcess, signal: NodeJS.Signals): Promise<number | null> {
    p.kill(signal);
    return ended(p);
  }

  /** Waits until get returns something. */
  async until<T>(what: string, get: () => Promise<T | undefined> | T | undefined): Promise<T> {
    const deadline = performance.now() + 60_000;
    for (;;) {
      const got = await get();
      if (got !== undefined) return got;
      if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}\n${this.logs.join("").slice(-20_000)}`);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }

  async thread(runtime: string): Promise<string> {
    return (await this.api.createThread({ scope: ["acme"], agent: { case: "runtime", value: runtime } })).threadId;
  }

  async submit(threadId: string, input: string, mode = SubmitMode.QUEUE): Promise<string> {
    return (await this.api.submit({ threadId, input: user(input), mode })).turnId;
  }

  async events(threadId: string): Promise<Event[]> {
    return (await this.api.listEvents({ threadId })).events;
  }

  /** Waits for the end of a turn, and returns the data of its last event. */
  end(threadId: string, turn: string): Promise<{ status: string; result?: unknown; error?: string }> {
    return this.until(`turn ${turn} to end`, async () => {
      const last = (await this.events(threadId)).find((e) => e.turnId === turn && e.type === "turn.ended");
      return last && JSON.parse(text(last.data));
    });
  }
}
