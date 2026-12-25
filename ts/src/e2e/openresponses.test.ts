// The Open Responses runtime against a real botcore: killed in the middle of its loop, it stores
// the same as a run that wasn't, and it stores the same as the Go SDK's.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import * as http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import type { TestContext } from "node:test";

import { fromBinary } from "@bufbuild/protobuf";

import { SubmitMode } from "../gen/botcore/v1/client_pb.js";
import * as pb from "../gen/botcore/v1/runtime_pb.js";
import { Endpoint } from "../openresponsestest/index.js";
import type { Script } from "../openresponsestest/index.js";
import { ended, inRepository, listen, required, skip, token, user, World } from "./harness.js";

const world = new World();
const temp = mkdtempSync(join(tmpdir(), "botcore-ts-"));

/** Pays, reads and adds in the first turn, and adds in the second. Each ends with a message that holds the whole conversation. */
const orders: Script = (r) => {
  if (r.user() === "order" && r.round() === 0) {
    return {
      reasoning: "three things to do",
      text: "Let me see.",
      calls: [
        { id: "pay-1", name: "pay", arguments: `{"order":"o-1"}` },
        { id: "read-1", name: "read" },
        { id: "add-1", name: "add", arguments: `{"b":2,"a":40}` },
      ],
    };
  }
  if (r.user() === "thanks" && r.round() === 0) return { calls: [{ id: "add-2", name: "add", arguments: `{"a":1,"b":1}` }] };
  return { reasoning: "done", text: r.transcript().join(" | ") };
};

/** What the calls of a runner to botcore are, by the name of the method, and where to find the step's key. */
const methods: Record<string, (body: Uint8Array) => string> = {
  BeginStep: (b) => fromBinary(pb.BeginStepRequestSchema, b).key,
  CommitStep: (b) => fromBinary(pb.CommitStepRequestSchema, b).key,
  StreamText: (b) => fromBinary(pb.StreamTextRequestSchema, b).stepKey,
  AcceptTurn: () => "",
  EndTurn: () => "",
};

/**
 * Stands between a runner and botcore, and kills the runner at one point: before a call is passed
 * on, or after botcore has answered it but before the runner has seen the answer. All work of a turn
 * lies between two such calls. A point is written like "before CommitStep model/0 #1", for the first
 * call of that kind.
 */
class Proxy {
  readonly points: string[] = [];
  runner: ChildProcess | undefined;
  readonly #server: http.Server;
  readonly #seen = new Map<string, number>();

  constructor(readonly killAt?: string) {
    this.#server = http.createServer((req, res) => void this.#pass(req, res).catch(() => res.destroy()));
  }

  start = () => listen(this.#server);

  close(): void {
    this.#server.close();
    this.#server.closeAllConnections();
  }

  /** Kills the runner if this is the point for it, and says whether it did. */
  async #at(when: string, method: string, key: string): Promise<boolean> {
    const name = [when, method, key].filter(Boolean).join(" ");
    const n = (this.#seen.get(name) ?? 0) + 1;
    this.#seen.set(name, n);
    const point = `${name} #${n}`;
    this.points.push(point);
    if (point !== this.killAt) return false;
    await world.kill(this.runner!, "SIGKILL");
    return true;
  }

  async #pass(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const parts: Buffer[] = [];
    for await (const part of req) parts.push(part);
    const body = Buffer.concat(parts);
    const method = req.url!.split("/").pop()!;
    const key = methods[method]?.(body);
    // A runner that died before its call never made it. That its connection is closed may not be
    // known here yet.
    if (key !== undefined && (await this.#at("before", method, key))) return void res.destroy();
    if (res.destroyed) return;
    const on = http.request(world.url + req.url, { method: req.method, headers: req.headers });
    res.once("close", () => on.destroy());
    const answer = await new Promise<http.IncomingMessage>((resolve, reject) => on.once("response", resolve).once("error", reject).end(body));
    if (key !== undefined) await this.#at("after", method, key);
    res.writeHead(answer.statusCode!, answer.headers);
    res.flushHeaders();
    answer.on("error", () => res.destroy()).pipe(res);
  }
}

interface Scenario {
  script: Script;
  /** The input of each turn. */
  turns: string[];
  answer?: unknown;
  /** Starts a runner. The default is the one in TypeScript. */
  start?: (env: Record<string, string>) => ChildProcess;
  killAt?: string;
}

/** Plays a scenario with one thread, a model and a payment service of its own. When the runner dies, another starts. */
async function play(t: TestContext, name: string, { script, turns: inputs, answer = { approve: true }, start, killAt }: Scenario) {
  const model = await Endpoint.start(script);
  const charges = new Map<string, number>();
  const th = await world.thread(name);
  const services = http.createServer((req, res) => {
    const order = new URL(req.url!, "http://localhost").searchParams.get("order");
    if (order !== null) return void res.end(JSON.stringify({ count: charges.get(order) ?? 0 }));
    // The gate steers the running turn, which is waiting for the answer. The key makes this happen
    // once, however often the tool that calls it runs.
    if (req.url === "/gate") {
      const steer = { threadId: th, input: user("hurry"), key: "hurry", mode: SubmitMode.STEER };
      return void world.api.submit(steer).then(() => res.end(), () => res.writeHead(500).end());
    }
    let body = "";
    req.on("data", (b: Buffer) => (body += b.toString())).on("end", () => {
      const { order } = JSON.parse(body) as { order: string };
      const n = (charges.get(order) ?? 0) + 1;
      charges.set(order, n);
      res.end(JSON.stringify({ charge_id: `ch_${order}_${n}` }));
    });
  });
  const proxy = new Proxy(killAt);
  const servicesUrl = await listen(services);
  const env = {
    BOTCORE_URL: await proxy.start(), BOTCORE_TOKEN: token,
    ORRUNNER_NAME: name, ORRUNNER_MODEL_URL: model.url, ORRUNNER_SERVICES_URL: servicesUrl, ORRUNNER_GATE_URL: `${servicesUrl}/gate`,
  };
  start ??= (env) => world.script("orrunner.js", env);
  let runner = (proxy.runner = start(env));
  t.after(async () => {
    await world.kill(runner, "SIGKILL");
    for (const s of [model, proxy, services]) s.close();
    services.closeAllConnections();
  });

  let deaths = 0;
  const turns: string[] = [];
  for (const input of inputs) {
    const turnId = await world.submit(th, input);
    turns.push(turnId);
    const answered = new Set<string>();
    await world.until(`turn "${input}" of ${name} to end`, async () => {
      if (runner.exitCode !== null || runner.signalCode !== null) {
        deaths++;
        runner = start(env);
      }
      const log = (await world.events(th)).filter((e) => e.turnId === turnId);
      for (const q of log.filter((e) => e.type === "question" && !answered.has(e.stepKey))) {
        answered.add(q.stepKey);
        await world.api.answer({ threadId: th, turnId, key: q.stepKey, answer: new TextEncoder().encode(JSON.stringify(answer)) });
      }
      return log.find((e) => e.type === "turn.ended");
    });
  }
  assert.deepEqual(model.problems, [], "the endpoint refused a request");
  if (killAt) await world.until(`the runner to die ${killAt}`, () => (proxy.points.includes(killAt) && ended(proxy.runner!).then(() => true)) || undefined);
  return { th, turns, charges, ran: model.ran, points: proxy.points, deaths, ...(await stored(th, turns)) };
}

/**
 * What the database has of a thread, with its JSON as Postgres writes it, so that nothing is lost to
 * a parser. Turns are numbered, because their ids are random, and left out are times.
 */
async function stored(th: string, turns: string[]) {
  const rows = async (query: string) => (await world.db.query<Record<string, string | number>>(query, [th])).rows;
  const numbered = (list: Record<string, string | number>[]) =>
    list.map(({ turn, ...rest }) => [turns.indexOf(String(turn)) + 1, ...Object.values(rest)].join(" "));
  const events = await rows("SELECT turn_id AS turn, step_key, type, id, data::text FROM events WHERE thread_id = $1 ORDER BY seq");
  const texts = events.filter((e) => e.type === "step.text");
  return {
    /** All events, except those of early text: how that is cut into pieces depends on time. */
    all: numbered(events.filter((e) => e.type !== "step.text")),
    /**
     * The events that have to be the same after a kill. botcore's turn.started, turn.parked,
     * step.retried and step.unknown come once per attempt, park or kill, and a step that looked an
     * outcome up stands for the one it is about.
     */
    lasting: numbered(
      events
        .filter((e) => !["step.text", "turn.started", "turn.parked", "step.retried", "step.unknown"].includes(String(e.type)))
        .map((e) => ({ ...e, step_key: String(e.step_key).replace(/\/unknown$/, "") })),
    ),
    /** The early text of each step. */
    text: Object.entries(Object.groupBy(texts, (e) => `${turns.indexOf(String(e.turn)) + 1} ${e.step_key}`)).map(
      ([step, pieces]) => `${step} ${pieces!.map((p) => (JSON.parse(String(p.data)) as { text: string }).text).join("")}`,
    ),
    steps: numbered(
      await rows(`SELECT s.turn_id AS turn, s.key, s.kind, s.effect, s.state, s.attempts, s.value::text, s.error
        FROM steps s JOIN turns t ON t.id = s.turn_id WHERE t.thread_id = $1 ORDER BY s.created_at`),
    ),
    ends: numbered(await rows("SELECT id AS turn, status, attempts, result::text, error FROM turns WHERE thread_id = $1 ORDER BY n")),
  };
}

// Without a kill, these are the points of a run. Every kind of boundary is here, and all those of the
// payment. BOTCORE_TEST_EVERY_POINT=1 kills at each point there is.
const some = [
  "before AcceptTurn #1",
  "after AcceptTurn #1",
  "after BeginStep steer/0 #1",
  "after BeginStep model/0 #1",
  "before CommitStep model/0 #1",
  "after BeginStep approve/0/0/pay-1 #1",
  "after BeginStep approve/0/0/pay-1 #2",
  "before BeginStep tool/0/0/pay-1 #1",
  "after BeginStep tool/0/0/pay-1 #1",
  "before CommitStep tool/0/0/pay-1 #1",
  "after CommitStep tool/0/0/pay-1 #1",
  "before CommitStep tool/0/1/read-1 #1",
  "after BeginStep steer/1 #1",
  "before StreamText model/1 #1",
  "before EndTurn #1",
  "after EndTurn #1",
  "before AcceptTurn #2",
];

describe("the Open Responses runtime on a real botcore", { skip }, () => {
  before(() => world.start());
  after(async () => {
    await world.stop();
    rmSync(temp, { recursive: true, force: true });
  });

  test("a runner that is killed in the middle of the loop", { timeout: 600_000, concurrency: 7 }, async (t) => {
    const scenario = { script: orders, turns: ["order", "thanks"] };
    const clean = await play(t, `or-clean-${world.id}`, scenario);
    assert.match(clean.ends[0]!, / done 1 "user: order \| reasoning \| assistant: Let me see\. \| .*output: charged o-1 \| output: a page \| output: 42 \| user: hurry/);
    assert.deepEqual([...clean.charges], [["o-1", 1]]);
    assert.equal(clean.deaths, 0);
    for (const point of some) assert.ok(clean.points.includes(point), `no point ${point} in ${clean.points.join(", ")}`);

    // They mostly wait for a lease to run out, so several run at once.
    const points = process.env.BOTCORE_TEST_EVERY_POINT ? clean.points : some;
    await Promise.all(
      points.map((killAt, i) =>
        t.test(killAt, async (t) => {
          const run = await play(t, `or-${i}-${world.id}`, { ...scenario, killAt });
          assert.ok(run.ends.every((end) => / done /.test(end)), run.ends.join("\n"));
          assert.ok(run.deaths > 0 || killAt === clean.points.at(-1), "no other runner took over");
          assert.deepEqual([run.ran.get("read")?.size, run.ran.get("add")?.size], [1, 2]);
          if (killAt === "after BeginStep tool/0/0/pay-1 #1") {
            // It was told to run the tool and died first. The look-up finds no charge, so the model
            // is told that, and from there on the conversation is another one.
            assert.equal(run.charges.size, 0);
            const paid = clean.lasting.findIndex((e) => e.startsWith("1 tool/0/0/pay-1 "));
            assert.deepEqual(run.lasting.slice(0, paid), clean.lasting.slice(0, paid));
            assert.equal(run.lasting.length, clean.lasting.length);
            assert.match(run.lasting[paid]!, /not charged o-1/);
            return;
          }
          assert.deepEqual([...run.charges], [["o-1", 1]]);
          assert.deepEqual(run.lasting, clean.lasting);
        }),
      ),
    );
  });

  // The two SDKs run the same conversations with the same model and the same tools, and botcore has
  // to be told the same, call by call.
  test("stores what the Go SDK's stores", { timeout: 300_000 }, async (t) => {
    const orrunner = join(temp, "orrunner");
    try {
      execFileSync("go", ["version"]);
    } catch (err) {
      if (required) throw err;
      return t.skip("Go is not installed");
    }
    execFileSync("go", ["build", "-o", orrunner, "./cmd/orrunner"], { cwd: inRepository("example"), stdio: ["ignore", "ignore", "inherit"] });
    const go = (env: Record<string, string>) => world.program(orrunner, [], env);

    const odd: Script = (r) => {
      if (r.round() > 0) return { text: r.transcript().join(" | ") };
      switch (r.user()) {
        case "numbers":
          return {
            events: [`{"type":"acme:trace","n":[1.50,-0,1e2,1E-7,12345678901234567890123,0.12345678901234567890]}`, `{"n":1,"s":"<é & 😀\\u2028>"}`],
            items: [`{"type":"acme:thing","id":7,"content":{"b":[2.10,9007199254740993],"a":null}}`, `{"type":"acme:thing","id":"t1","name":3}`],
            reasoning: "a <b> & \"c\"\n😀",
            text: "é 😀 <x> & y\u2028",
          };
        case "calls":
          return {
            calls: [
              { id: "c1", name: "no\u0001such \"tööl\"\u200b" },
              { id: "c2", name: "add", arguments: `{"a` },
              { id: "c3", name: "read", arguments: "  " },
              { id: "c4", name: "add", arguments: `{"a":1, "b":2, "c":"<&>"}` },
              { id: "c5", name: "pay", arguments: `{"order":"o-1", "fee":1.50, "big":12345678901234567890123, "z":"\\u00e9<"}` },
            ],
          };
        case "refusal":
          return { items: [`{"type":"message","id":"r1","role":"assistant","content":[{"type":"refusal","refusal":"I can't"}]}`] };
        case "bare":
          return { reasoning: "hm", text: "one two", bare: true };
        case "refused":
          return { status: 429, text: "slow down" };
        case "failed":
          return { text: "half", fail: "overloaded" };
        case "incomplete":
          return { text: "half", incomplete: "max_output_tokens" };
        case "broken":
          return { items: [`{"type":"function_call","name":"f"}`] };
        default:
          return { text: r.transcript().join(" | ") };
      }
    };
    const forever: Script = () => ({ calls: [{ name: "add" }] });
    const scenarios: Record<string, Scenario> = {
      orders: { script: orders, turns: ["order", "thanks"] },
      odd: {
        script: odd,
        turns: ["numbers", "calls", "refusal", "bare", "refused", "failed", "incomplete", "broken", "bye"],
        answer: { approve: false, reason: "too <much>" },
      },
      forever: { script: forever, turns: ["go"] },
    };
    for (const [name, scenario] of Object.entries(scenarios)) {
      await t.test(name, async (t) => {
        const [ours, theirs] = await Promise.all([
          play(t, `ts-${name}-${world.id}`, scenario),
          play(t, `go-${name}-${world.id}`, { ...scenario, start: go }),
        ]);
        for (const what of ["all", "text", "steps", "ends"] as const) assert.deepEqual(ours[what], theirs[what], what);
        const calls = (points: string[]) => points.filter((p) => !p.includes(" StreamText "));
        assert.deepEqual(calls(ours.points), calls(theirs.points), "the calls to botcore");
      });
    }
  });
});
