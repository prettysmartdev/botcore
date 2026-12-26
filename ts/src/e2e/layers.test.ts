// The check of the layers has to find what it is there for.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

type Check = (files: Record<string, string>) => string[];
const script = new URL("../../scripts/layers.mjs", import.meta.url).href;
const { check } = (await import(script)) as { check: Check };

test("the check of the layers", () => {
  // Not written out below, because this file is checked too.
  const wire = "../wire/index.js";
  const guard = `import "../guard/acp.js";\n`;
  assert.deepEqual(check({ "acp/index.ts": guard + `import { run } from "../runtime/index.js";` }), []);
  assert.deepEqual(check({ "wire/telemetry.ts": `import { context } from "@opentelemetry/api";` }), []);
  assert.deepEqual(check({ "bff/a.ts": `import { active } from "../wire/telemetry.js";` }), []);
  assert.deepEqual(check({ "runtime/a.test.ts": `import { state } from "../wiretest/index.js";` }), []);
  for (const [name, code, want] of [
    ["core/a.ts", `import { Conn } from "../wire/index.js";`, /core may not import wire/],
    ["runtime/a.ts", `import type {\n  Event,\n} from "../gen/botcore/v1/common_pb.js";`, /runtime may not import gen/],
    ["runtime/a.ts", `export { start } from "../wiretest/index.js";`, /runtime may not import wiretest/],
    ["runtime/a.ts", `const c = await import("@connectrpc/connect");`, /runtime may not use this package/],
    ["acp/a.ts", `import { TurnRun } from "../runtime/turn.js";`, /only the public API of runtime/],
    ["acp/a.ts", `import { openResponses } from "../openresponses/index.js";`, /acp may not import openresponses/],
    ["bff/a.ts", `import { context } from "@opentelemetry/api";`, /bff may not use this package/],
    ["client/a.ts", `import { context } from "@opentelemetry/api";`, /client may not use this package/],
    ["wire/a.ts", `import { context } from "@opentelemetry/api";`, /only wire\/telemetry.ts may use this package/],
    ["bff/a.ts", `import { Conn } from "../wire/index.js";`, /bff may not import wire/],
    ["browser/a.ts", `import type { Client } from "../client/index.js";`, /browser may not import client/],
    ["browser/a.ts", `import { Buffer } from "node:buffer";`, /a browser doesn't have it/],
    ["acp/index.ts", `import { run } from "../runtime/index.js";\n${guard}`, /the first import has to be/],
    ["other/a.ts", ``, /no rule/],
    // However it is written.
    ["core/a.ts", `import { Conn } from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `import '${wire}';`, /core may not import wire/],
    ["core/a.ts", `import{Conn}from"${wire}";`, /core may not import wire/],
    ["core/a.ts", `const a = 1; import type { Conn } from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `import {\n  a, // it's one; (or two)\n} from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `import { "a b" as c } from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `export * from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `export type { Conn } from '${wire}';`, /core may not import wire/],
    ["core/a.ts", `const w = await import('${wire}');`, /core may not import wire/],
    ["core/a.ts", "const w = await import(`" + wire + "`);", /core may not import wire/],
    ["core/a.ts", `const w = await import(/* why */ '${wire}');`, /core may not import wire/],
    ["core/a.ts", `let c: import('${wire}').Conn;`, /core may not import wire/],
    ["core/a.ts", `const w = require('${wire}');`, /core may not import wire/],
    ["core/a.ts", `import w = require("${wire}");`, /core may not import wire/],
    ["core/a.ts", `const w = await import(name);`, /its layer can't be checked/],
  ] as const) {
    const problems = check({ [name]: code });
    assert.equal(problems.length, 1, code);
    assert.match(problems[0]!, want);
  }
});

test("the check of what a layer passes on", () => {
  const wire = "../wire/index.js";
  const core = "../core/index.js";
  const layer = (name: string, code: string) => check({ [`${name}/a.ts`]: code });
  for (const [name, code] of [
    ["client", `export { hasCode } from "${core}";\nexport type { Event } from "${core}";`],
    ["client", `import { Conn } from "${wire}";\nexport class Client { readonly #conn: Conn; }`],
    ["client", `import type { Conn } from "${wire}";\nexport interface Config { url: string }\nexport { Client } from "./client.js";`],
    ["client", `import { conns } from "${wire}";\nexport const all = conns.map((c) => c.url);\nexport const first = conns[0];`],
    ["client", `import { hasCode } from "${core}";\nexport { hasCode };`],
    ["bff", `export { BotcoreError } from "../client/index.js";`],
    ["wire", `export * from "./types.js";`],
  ] as const) {
    assert.deepEqual(layer(name, code), [], code);
  }
  for (const [name, code] of [
    ["client", `export { isRetryable } from "${wire}";`],
    ["client", `export { isRetryable as canRetry } from '${wire}';`],
    ["client", `export type { Selector } from "${wire}";`],
    ["client", `export * from "${wire}";`],
    ["client", `export type * from "${wire}";`],
    ["client", `export * as wire from "${wire}";`],
    ["client", `export {\n  Conn, // it's one\n} from "${wire}";`],
    ["client", `import { Conn } from "${wire}";\nexport { Conn };`],
    ["client", `import { Conn as C } from "${wire}";\nexport { Client, C as Conn };`],
    ["client", `import type { Selector } from "${wire}";\nexport type Which = Selector;`],
    ["client", `import type * as t from "${wire}";\nexport type Which = t.Selector;`],
    ["client", `import * as w from "${wire}";\nexport const again: (e: unknown) => boolean = w.isRetryable;`],
    ["client", `import { Conn } from "${wire}";\nexport default Conn;`],
    ["client", `export type Which = import("${wire}").Selector;`],
    ["wire", `export { sleep } from "${core}";`],
    ["wire", `export type { Event } from "../gen/botcore/v1/common_pb.js";`],
  ] as const) {
    const problems = layer(name, code);
    assert.equal(problems.length, 1, code);
    assert.match(problems[0]!, /src\/(client\/a\.ts: passes on .*: client may pass on only core|wire\/a\.ts: passes on .*: wire may pass on only @opentelemetry\/api)$/);
  }
});

test("the script fails if a rule is broken", () => {
  const src = mkdtempSync(join(tmpdir(), "layers-"));
  const run = () => spawnSync(process.execPath, [fileURLToPath(script), src], { encoding: "utf8" });
  try {
    mkdirSync(join(src, "core"));
    writeFileSync(join(src, "core", "a.ts"), `export const a = 1;\n`);
    assert.equal(run().status, 0);
    writeFileSync(join(src, "core", "b.ts"), `export { Conn } from '${"../wire/index.js"}';\n`);
    const { status, stderr } = run();
    assert.equal(status, 1);
    assert.match(stderr, /src\/core\/b.ts: imports ..\/wire\/index.js: core may not import wire/);
  } finally {
    rmSync(src, { recursive: true });
  }
});
