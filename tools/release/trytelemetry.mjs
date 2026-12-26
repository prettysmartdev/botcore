// Installs a packed @botcore/sdk in a project that has the API of OpenTelemetry already, in the
// oldest version that the SDK takes, and checks that both use the same copy. With two copies, the
// SDK would not see the providers that the program sets, and nothing would say so.
//
// Usage: node trytelemetry.mjs <botcore-sdk-….tgz>

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { filesOf } from "./npm.mjs";

const api = "@opentelemetry/api";

// What a program does, with providers of its own. Nothing listens at the URL.
const program = `
  import assert from "node:assert/strict";
  import { AsyncLocalStorage } from "node:async_hooks";
  import { subscribe } from "node:diagnostics_channel";
  import { createServer } from "node:http";
  import { context, metrics, ROOT_CONTEXT, trace } from "${api}";
  import { Client } from "@botcore/sdk/client";
  import { custom, run } from "@botcore/sdk/runtime";

  // A caller's span reaches botcore without a provider. With one, the call's span is below it, and
  // is active while the request is made. It all goes through a context manager of the program's.
  const active = new AsyncLocalStorage();
  const manager = {
    active: () => active.getStore() ?? ROOT_CONTEXT,
    with: (ctx, fn, self, ...args) => active.run(ctx, () => fn.apply(self, args)),
    bind: (_ctx, target) => target,
    enable: () => manager,
    disable: () => manager,
  };
  assert.ok(context.setGlobalContextManager(manager));
  const seen = [];
  const botcore = createServer((req, res) => (seen.push(req.headers.traceparent), res.writeHead(500).end()));
  await new Promise((resolve) => botcore.listen(0, "127.0.0.1", resolve));
  const during = [];
  subscribe("http.client.request.start", () => during.push(trace.getSpanContext(context.active())?.spanId));
  const caller = { traceId: "0c".repeat(16), spanId: "0d".repeat(8), traceFlags: 1 };
  const call = async () => {
    const near = new Client({ url: "http://127.0.0.1:" + botcore.address().port, token: "x" });
    await assert.rejects(context.with(trace.setSpanContext(ROOT_CONTEXT, caller), () => near.create({ scope: ["acme"], runtime: "echo" })));
    near.close();
  };
  await call();
  assert.deepEqual(seen, ["00-" + caller.traceId + "-" + caller.spanId + "-01"]);
  assert.deepEqual(during, [caller.spanId]);

  const spans = [];
  const parents = [];
  const gauges = {};
  const span = trace.wrapSpanContext({ traceId: "0a".repeat(16), spanId: "0b".repeat(8), traceFlags: 1 });
  trace.setGlobalTracerProvider({ getTracer: () => ({ startSpan: (name, _options, under) => (spans.push(name), parents.push(trace.getSpanContext(under)?.spanId), span) }) });
  const client = new Client({ url: "http://127.0.0.1:1", token: "x" });
  await assert.rejects(client.create({ scope: ["acme"], runtime: "echo" }), { name: "TransportError" });
  await call();
  assert.deepEqual(spans, ["client.create", "client.create"]);
  assert.deepEqual(parents, [undefined, caller.spanId]);
  assert.equal(seen[1], "00-" + "0a".repeat(16) + "-" + "0b".repeat(8) + "-01");
  assert.equal(during.at(-1), "0b".repeat(8));
  botcore.close();

  const createObservableUpDownCounter = (name) => ({ addCallback: (fn) => fn({ observe: (n) => (gauges[name] = n) }) });
  metrics.setGlobalMeterProvider({ getMeter: () => ({ createObservableUpDownCounter, createCounter: () => ({ add() {} }) }) });
  const logger = { debug() {}, info() {}, warn() {}, error() {} };
  await run({ url: "http://127.0.0.1:1", token: "x", runtimes: [custom("echo", {}, () => {})], logger, signal: AbortSignal.timeout(200) });
  assert.deepEqual(Object.keys(gauges).sort(), ["botcore_sdk_threads_held", "botcore_sdk_threads_max"]);
`;

export function tryTelemetry(sdk) {
  const range = JSON.parse(filesOf(readFileSync(sdk)).get("package.json")).peerDependencies?.[api];
  const [, oldest] = /^>=(\d+\.\d+\.\d+) <2$/.exec(range) ?? [];
  assert.ok(oldest, `the SDK takes ${api} ${range}`);
  const project = mkdtempSync(join(tmpdir(), "botcore-try-"));
  try {
    writeFileSync(join(project, "package.json"), `{ "private": true, "type": "module" }\n`);
    const npm = (...args) => execFileSync("npm", args, { cwd: project, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] });
    npm("install", "--save-exact", `${api}@${oldest}`);
    npm("install", resolve(sdk));
    assert.deepEqual(npm("ls", api, "--all", "--parseable").trim().split("\n").length, 1, `there is more than one ${api}`);
    assert.equal(JSON.parse(readFileSync(join(project, "node_modules", api, "package.json"), "utf8")).version, oldest);
    writeFileSync(join(project, "program.js"), program);
    execFileSync(process.execPath, ["program.js"], { cwd: project, stdio: "inherit" });
  } finally {
    rmSync(project, { recursive: true, force: true });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) tryTelemetry(process.argv[2]);
