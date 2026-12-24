// The check of the layers has to find what it is there for.

import assert from "node:assert/strict";
import { test } from "node:test";

type Check = (files: Record<string, string>) => string[];
const script = new URL("../../scripts/layers.mjs", import.meta.url).href;
const { check } = (await import(script)) as { check: Check };

test("the check of the layers", () => {
  const guard = `import "../guard/acp.js";\n`;
  assert.deepEqual(check({ "acp/index.ts": `${guard}import { run } from "../runtime/index.js";` }), []);
  assert.deepEqual(check({ "runtime/a.test.ts": `import { state } from "../wiretest/index.js";` }), []);
  for (const [name, code, want] of [
    ["core/a.ts", `import { Conn } from "../wire/index.js";`, /core may not import wire/],
    ["runtime/a.ts", `import type {\n  Event,\n} from "../gen/botcore/v1/common_pb.js";`, /runtime may not import gen/],
    ["runtime/a.ts", `export { start } from "../wiretest/index.js";`, /runtime may not import wiretest/],
    ["runtime/a.ts", `const c = await import("@connectrpc/connect");`, /runtime may not use this package/],
    ["acp/a.ts", `import { TurnRun } from "../runtime/turn.js";`, /only the public API of runtime/],
    ["acp/a.ts", `import { openResponses } from "../openresponses/index.js";`, /acp may not import openresponses/],
    ["bff/a.ts", `import { Conn } from "../wire/index.js";`, /bff may not import wire/],
    ["browser/a.ts", `import type { Client } from "../client/index.js";`, /browser may not import client/],
    ["browser/a.ts", `import { Buffer } from "node:buffer";`, /a browser doesn't have it/],
    ["acp/index.ts", `import { run } from "../runtime/index.js";\n${guard}`, /the first import has to be/],
    ["other/a.ts", ``, /no rule/],
  ] as const) {
    const problems = check({ [name]: code });
    assert.equal(problems.length, 1, code);
    assert.match(problems[0]!, want);
  }
});
