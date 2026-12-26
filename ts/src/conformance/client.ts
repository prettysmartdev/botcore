// The TypeScript conformance client: the client and BFF parts, for conformance/README.md. It uses
// only the public API of the package.

import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";

import { Bff, nodeHandler } from "@botcore/sdk/bff";
import type { Login } from "@botcore/sdk/bff";
import { BotcoreError, Client, isRetryable, isUnreachable, Texts } from "@botcore/sdk/client";
import type { ConnectedRunner, ErrorCode, Event, Grant, Message, NewThread, Selector, StepText, Subscription, ThreadStatus, ThreadSummary, TurnSummary, Update } from "@botcore/sdk/client";

import { startTelemetry } from "./telemetry.js";
import type { TelemetryConfig } from "./telemetry.js";

/** The JSON in CONFORMANCE_CONFIG. */
interface Config extends TelemetryConfig {
  botcore_url: string;
  token: string;
  heartbeat_ms: number;
  max_stream_age_ms: number;
  login_recheck_ms: number;
  max_streams_per_login: number;
}

interface Command {
  id: number;
  op: string;
  grant?: Grant;
  thread: string;
  turn?: string;
  tree?: string;
}

/** The fields of the calls for tenants and for runtimes. */
interface Names {
  ids?: string[];
  limit?: number;
  page?: string;
}

const config = JSON.parse(process.env.CONFORMANCE_CONFIG ?? "") as Config;
const telemetry = await startTelemetry(config);
const root = new Client({ url: config.botcore_url, token: config.token, ...telemetry.providers });
const following = new Map<string, AbortController>();

const print = (line: unknown) => {
  const json = JSON.stringify(line, (_key, value: unknown) => (typeof value === "bigint" ? rawJSON(String(value)) : value));
  process.stdout.write(`${json}\n`);
};

/** An event with the fields that the BFF gives it. */
const event = (e: Event) => ({
  thread: e.thread,
  seq: e.seq,
  turn: e.turn || undefined,
  step_key: e.stepKey || undefined,
  type: e.type,
  id: e.id || undefined,
  data: e.data,
  time: e.time.toISOString(),
});

const text = ({ thread, turn, stepKey, attempt, offset, text }: StepText) => ({ thread, turn, step_key: stepKey, attempt, offset, text });

function update(u: Update, step: StepText | undefined) {
  const shown = { ...u, step: step && text(step) };
  if (u.type === "event") return { ...shown, event: event(u.event) };
  if (u.type === "text") return { ...shown, text: text(u.text) };
  return shown;
}

/** What the list ops take. */
interface Listed {
  under?: string[];
  runtime?: string;
  status?: ThreadStatus;
  id_prefix?: string;
  limit?: number;
  page?: string;
}

const listedThread = ({ botVersion, unfinishedTurns, runtimeVersion, questionOpen, leaseExpired, created, active, ...t }: ThreadSummary) => ({
  ...t,
  bot_version: botVersion,
  unfinished_turns: unfinishedTurns,
  runtime_version: runtimeVersion,
  question_open: questionOpen,
  lease_expired: leaseExpired,
  created: created.toISOString(),
  active: active.toISOString(),
});

const listedRunner = ({ maxThreads, heldThreads, connected, seen, ...r }: ConnectedRunner) => ({
  ...r,
  max_threads: maxThreads,
  held_threads: heldThreads,
  connected: connected.toISOString(),
  seen: seen.toISOString(),
});

const listedTurn = ({ runtimeVersion, questionOpen, created, started, ended, steps, moreSteps, ...t }: TurnSummary) => ({
  ...t,
  runtime_version: runtimeVersion,
  question_open: questionOpen,
  created: created.toISOString(),
  started: started?.toISOString() ?? null,
  ended: ended?.toISOString() ?? null,
  steps: steps.map(({ began, ...s }) => ({ ...s, began: began.toISOString() })),
  more_steps: moreSteps,
});

/** What a browser says about its login: a grant, an error, or the name of a session. */
type Said = Partial<Grant> & { error?: { code?: ErrorCode; message: string }; session?: string };

/** A login that the suite can change. `before` applies again after `times` calls, if that isn't 0. */
interface Session {
  login: Said | null | undefined;
  before: Said | null | undefined;
  times: number;
  asked: number;
}

const sessions = new Map<string, Session>();

function answer(said: Said | null | undefined): Login | undefined {
  if (!said) return undefined;
  const { error, ...grant } = said;
  if (error) throw error.code ? new BotcoreError(error.code, error.message) : new Error(error.message);
  return grant as Grant; // which may be none, and that is up to the BFF
}

function answerOf(name: string): Login | undefined {
  const session = sessions.get(name);
  if (!session) return undefined;
  session.asked++;
  const { login } = session;
  if (session.times > 0 && --session.times === 0) session.login = session.before;
  const grant = answer(login);
  return grant && { ...grant, key: name };
}

interface Selected {
  thread?: string;
  tree?: string;
  under?: string[];
  any_of?: Selected[];
}

const selector = ({ any_of, ...one }: Selected): Selector => (any_of ? { anyOf: any_of.map(selector) } : (one as Selector));

const problem = (err: unknown) => {
  console.error(err);
  return { code: err instanceof BotcoreError ? err.code : "", retryable: isRetryable(err), unreachable: isUnreachable(err) };
};

async function follow(name: string, subscription: Subscription): Promise<void> {
  const texts = new Texts();
  try {
    for await (const u of subscription) print({ sub: name, update: update(u, texts.add(u)) });
    print({ sub: name, end: {} });
  } catch (err) {
    print({ sub: name, end: following.get(name)!.signal.aborted ? {} : { error: problem(err) } });
  }
}

const ops: Record<string, (client: Client, command: never) => unknown> = {
  create: (client, thread: NewThread) => client.create(thread),
  submit: (client, { thread, ...input }: { thread: string; text?: string; messages?: Message[]; key?: string; mode?: "queue" | "steer" }) =>
    client.submit(thread, input),
  async answer(client, { thread, turn, key, answer }: { thread: string; turn: string; key: string; answer: unknown }) {
    const { accepted, refusal = "" } = await client.answer(thread, turn, key, answer);
    return { accepted, refusal };
  },
  async cancel(client, { thread, turn, tree }: Command) {
    await (turn ? client.cancelTurn(turn) : tree ? client.cancelTree(tree) : client.cancelThread(thread));
    return null;
  },
  async delete(client, { thread, tree }: Command) {
    await (tree ? client.deleteTree(tree) : client.delete(thread));
    return null;
  },
  async events(client, { thread, after = 0, limit = 0 }: { thread: string; after?: number; limit?: number }) {
    const page = await client.events(thread, { after, limit });
    return { events: page.events.map(event), last_seq: page.lastSeq };
  },
  async put_bot(client, bot: { name: string; runtime: string; refs?: Record<string, string> }) {
    const { bot: stored, created } = await client.putBot(bot);
    return { ...stored, created };
  },
  async list_threads(client, { under, runtime, status, id_prefix, limit = 0, page = "" }: Listed) {
    const list = await client.listThreads({ under, runtime, status, idPrefix: id_prefix }, { limit, page });
    return { threads: list.threads.map(listedThread), next: list.next };
  },
  async all_threads(client, { under, runtime, status, id_prefix }: Listed) {
    const ids: string[] = [];
    for await (const { id } of client.allThreads({ under, runtime, status, idPrefix: id_prefix })) ids.push(id);
    return ids;
  },
  async list_runners(client, { limit = 0, page = "" }: { limit?: number; page?: string }) {
    const list = await client.listRunners({ limit, page });
    return { runners: list.runners.map(listedRunner), next: list.next };
  },
  async all_runners(client) {
    const ids: string[] = [];
    for await (const { id } of client.allRunners()) ids.push(id);
    return ids;
  },
  async list_turns(client, { thread, limit = 0, page = "" }: { thread: string; limit?: number; page?: string }) {
    const list = await client.listTurns(thread, { limit, page });
    return { turns: list.turns.map(listedTurn), next: list.next };
  },
  async all_turns(client, { thread }: { thread: string }) {
    const turns: ReturnType<typeof listedTurn>[] = [];
    for await (const turn of client.allTurns(thread)) turns.push(listedTurn(turn));
    return turns;
  },
  async list_tenants(client, { ids, limit = 0, page = "" }: Names) {
    const { tenants, next } = await client.listTenants({ ids }, { limit, page });
    return { names: tenants, next };
  },
  async all_tenants(client, { ids }: Names) {
    const tenants = [];
    for await (const tenant of client.allTenants({ ids })) tenants.push(tenant);
    return tenants;
  },
  async list_runtimes(client, { ids, limit = 0, page = "" }: Names) {
    const { runtimes, next } = await client.listRuntimes({ ids }, { limit, page });
    return { names: runtimes, next };
  },
  async all_runtimes(client, { ids }: Names) {
    const runtimes = [];
    for await (const runtime of client.allRuntimes({ ids })) runtimes.push(runtime);
    return runtimes;
  },
  get_bot: (client, { name, version = 0 }: { name: string; version?: number }) => client.getBot(name, { version }),
  subscribe(client, { sub, selector: s, cursor, start }: { sub: string; selector: Selected; cursor?: string; start?: "now" | "beginning" }) {
    const stop = new AbortController();
    following.set(sub, stop);
    void follow(sub, client.subscribe(selector(s), { cursor, start, signal: stop.signal }));
    return null;
  },
  unsubscribe(_client, { sub }: { sub: string }) {
    following.get(sub)?.abort();
    return null;
  },
  login(_client, { session, login, times = 0 }: { session: string; login: Said | null; times?: number }) {
    const { login: before, asked = 0 } = sessions.get(session) ?? {};
    sessions.set(session, { login, before, times, asked });
    return asked;
  },
  asked: (_client, { session }: { session: string }) => sessions.get(session)?.asked ?? 0,
  close_streams(_client, { session }: { session: string }) {
    bff.closeStreams(session);
    return null;
  },
};

async function run(command: Command): Promise<void> {
  const { id, op, grant } = command;
  try {
    const does = ops[op];
    if (!does) throw new Error(`there is no op ${op}`);
    print({ id, ok: (await does(grant ? root.withGrant(grant) : root, command as never)) ?? null });
  } catch (err) {
    print({ id, error: problem(err) });
  }
}

const bff = new Bff({
  client: root,
  path: "/bff",
  // The app's login is the browser's word here. No real app may do that.
  login(request) {
    const said = request.headers.get("Conformance-Login");
    if (!said) return undefined;
    const login = JSON.parse(decodeURIComponent(said)) as Said | null;
    return login?.session ? answerOf(login.session) : answer(login);
  },
  heartbeat: config.heartbeat_ms,
  maxStreamAge: config.max_stream_age_ms,
  loginRecheck: config.login_recheck_ms || -1,
  maxStreamsPerLogin: config.max_streams_per_login,
});
const server = http.createServer(nodeHandler(bff));
server.listen(0, "127.0.0.1", () => {
  print({ bff_url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/bff` });
  createInterface({ input: process.stdin })
    .on("line", (line) => void run(JSON.parse(line) as Command))
    .on("close", () => void telemetry.stop().finally(() => process.exit(0)));
});

// Node 22 has it, and TypeScript's library doesn't know it yet.
const { rawJSON } = JSON as unknown as { rawJSON(text: string): unknown };
