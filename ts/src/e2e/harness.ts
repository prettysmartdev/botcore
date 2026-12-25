// A real botcore on a real database, for the tests that need one. They need
// BOTCORE_TEST_DATABASE_URL and bin/botcore, which `make build` makes.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomBytes, randomInt } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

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

export const token = "token-of-the-e2e-tests";
export const text = (b: Uint8Array) => new TextDecoder().decode(b);
export const user = (input: string) => [{ role: "user", text: input }];

/** Listens on a free port, and returns where. */
export async function listen(server: http.Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/**
 * An address that nobody listens on. Its port is one that the system gives to nobody by itself, so
 * that it stays free while botcore is restarted, unless another World happens to choose it too.
 */
async function freeAddress(): Promise<string> {
  for (let tries = 0; tries < 100; tries++) {
    const port = 10_000 + randomInt(22_000);
    const probe = http.createServer();
    const free = await new Promise<boolean>((resolve) => {
      probe.once("error", () => resolve(false));
      probe.listen(port, "127.0.0.1", () => resolve(true));
    });
    if (!free) continue;
    await new Promise((resolve) => probe.close(resolve));
    return `127.0.0.1:${port}`;
  }
  throw new Error("found no port that is free");
}

/** Waits until a program has ended, and returns its exit code. */
export async function ended(p: ChildProcess): Promise<number | null> {
  if (p.exitCode === null && p.signalCode === null) await new Promise((resolve) => p.once("exit", resolve));
  return p.exitCode;
}

/** One botcore with a database of its own, and the programs that work with it. */
export class World {
  /** Is part of every name that others on the database could also use. */
  readonly id = randomBytes(6).toString("hex");
  /** What the programs wrote. */
  readonly logs: string[] = [];
  readonly db = new pg.Client(database);
  url = "";
  api!: Client<typeof ClientService>;

  readonly #schema = `ts_${this.id}`;
  readonly #programs = new Set<ChildProcess>();
  #connected = false;
  #dir: string | undefined;
  #serve!: () => ChildProcess;
  #botcore!: ChildProcess;

  /** The settings that botcore runs with. */
  env: Record<string, string> = {};

  /** On sqlite, there is no `db`. */
  constructor(readonly database: "postgres" | "sqlite" = "postgres") {}

  /** address is where to try to listen first. */
  async start(address?: string): Promise<void> {
    assert.ok(existsSync(bin), `${bin} is not there; run make build`);
    this.env = { BOTCORE_DATABASE_URL: this.database === "sqlite" ? this.#sqlite() : await this.#postgres(), BOTCORE_TOKEN: token };

    assert.equal(await ended(this.program(bin, ["migrate"], this.env)), 0, this.logs.join(""));
    this.#serve = () => this.program(bin, ["serve", "--listen", new URL(this.url).host, "--lease-ttl", "5s", "--sweep-interval", "100ms"], this.env);
    this.url = `http://${address ?? (await freeAddress())}`;
    for (let tries = 1; !(await this.#serves()); tries++) {
      assert.ok(tries < 10, `ten addresses were taken, ${this.url} last`);
      this.url = `http://${await freeAddress()}`;
    }
    const transport = createConnectTransport({
      baseUrl: this.url,
      httpVersion: "1.1",
      interceptors: [
        (next) => (req) => {
          req.header.set("Authorization", `Bearer ${token}`);
          req.header.set("Botcore-Protocol-Version", "2");
          return next(req);
        },
      ],
    });
    this.api = createClient(ClientService, transport);
    await this.until("botcore", () => this.thread("nobody").then(() => true, () => undefined));
  }

  /**
   * Starts botcore and waits until it serves. False if somebody else has the address. That is not
   * enough to know that somebody answers there: it could be the botcore of another World, which
   * takes the same calls and has another database.
   */
  async #serves(): Promise<boolean> {
    const p = this.#serve();
    this.#botcore = p;
    let said = "";
    for (const out of [p.stdout!, p.stderr!]) out.on("data", (b: Buffer) => (said += b.toString()));
    let closed = false;
    p.once("close", () => (closed = true));
    await this.until("botcore to serve", () => said.includes("botcore is serving") || closed || undefined);
    if (said.includes("botcore is serving")) return true;
    assert.match(said, /address already in use/, "botcore ended instead of serving");
    return false;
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

  /** Kills botcore the way a crash does, and starts it again on the same port. */
  async restart(): Promise<void> {
    await this.kill(this.#botcore, "SIGKILL");
    for (const deadline = performance.now() + 20_000; !(await this.#serves()); ) {
      assert.ok(performance.now() < deadline, `somebody else has taken ${this.url}`);
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }

  async stop(): Promise<void> {
    for (const p of [...this.#programs].reverse()) await this.kill(p, "SIGKILL");
    if (this.#dir) rmSync(this.#dir, { recursive: true, force: true });
    if (!this.#connected) return;
    await this.db.query(`DROP SCHEMA IF EXISTS ${this.#schema} CASCADE`);
    await this.db.end();
  }

  /** Starts a program, which is killed at the end if it still runs. */
  program(path: string, args: string[], env: Record<string, string>): ChildProcess {
    const p = spawn(path, args, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    p.stdout.on("data", (b: Buffer) => this.logs.push(b.toString()));
    p.stderr.on("data", (b: Buffer) => this.logs.push(b.toString()));
    p.once("exit", () => this.#programs.delete(p));
    this.#programs.add(p);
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
