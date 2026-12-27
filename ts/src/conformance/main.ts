// The TypeScript conformance runner. conformance/README.md is its specification, and it uses only
// the public API of the package, as every runner does.

import { acp, Dir } from "@botcore/sdk/acp";
import { openResponses } from "@botcore/sdk/openresponses";
import type { Tool, ToolCall } from "@botcore/sdk/openresponses";
import { run } from "@botcore/sdk/runtime";
import type { Capabilities, Effect, Logger, Runtime } from "@botcore/sdk/runtime";

import { scripted } from "./script.js";
import { Suite } from "./suite.js";
import { startTelemetry } from "./telemetry.js";
import type { TelemetryConfig } from "./telemetry.js";

/** The JSON in CONFORMANCE_CONFIG. */
interface Config extends TelemetryConfig {
  botcore_url: string;
  suite_url: string;
  token: string;
  runner_id: string;
  max_turns: number;
  idle_ms: number;
  finish_ms?: number;
  runtimes: Spec[];
}

type Spec =
  | { kind: "script"; name: string; version?: string; pause?: boolean; capabilities: Capabilities }
  | { kind: "openresponses"; name: string; version?: string; tools?: ToolSpec[] }
  | { kind: "acp"; name: string; command: string[]; root: string };

interface ToolSpec {
  name: string;
  effect: Effect;
  approval?: boolean;
  unknown?: boolean;
}

const config = JSON.parse(process.env.CONFORMANCE_CONFIG ?? "") as Config;
const suite = new Suite(config.suite_url);

const write = (level: string) => (message: string, fields?: Record<string, unknown>) =>
  console.error(`${new Date().toISOString()} ${level} ${message}`, fields ?? "");
const logger: Logger = { debug: write("DEBUG"), info: write("INFO"), warn: write("WARN"), error: write("ERROR") };

function runtime(spec: Spec): Runtime {
  const { name } = spec;
  switch (spec.kind) {
    case "script":
      return scripted({ ...spec, runnerId: config.runner_id, suite });
    case "openresponses":
      return openResponses({ name, version: spec.version, baseUrl: config.suite_url, model: "scripted", tools: (spec.tools ?? []).map(tool) });
    case "acp":
      return acp({ name, command: spec.command, workspace: new Dir(spec.root), logger });
    default:
      throw new Error(`unknown kind of runtime: ${(spec as Spec).kind}`);
  }
}

function tool({ name, effect, approval = false, unknown = false }: ToolSpec): Tool {
  const call = (unknown: boolean) => ({ tool, id, args, idempotencyKey, signal }: ToolCall) =>
    suite.tool({ tool, call_id: id, arguments: args, idempotency_key: idempotencyKey, unknown }, signal);
  return { name, effect, approval, run: call(false), ...(unknown && { unknown: call(true) }) };
}

// Nothing is written to it. It ends with the suite, also if that is killed.
process.stdin.once("end", () => {
  logger.error("the suite is gone");
  process.exit(1);
});
process.stdin.resume();
process.stdin.unref?.(); // the process ends with run. A file, as /dev/null is one, has no unref

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
const telemetry = await startTelemetry(config);
// An error ends the process with the code 1.
await run({
  url: config.botcore_url,
  token: config.token,
  runnerId: config.runner_id,
  runtimes: config.runtimes.map(runtime),
  maxThreads: config.max_turns,
  idleTimeout: config.idle_ms,
  finishTimeout: config.finish_ms ?? 0,
  logger,
  signal: stop.signal,
  ...telemetry.providers,
});
await telemetry.stop();
