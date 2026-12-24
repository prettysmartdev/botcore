// Checks the layers of the SDK, as aspec/architecture/grand-architecture.md has them, from
// each file's real imports, tests included. The name of a layer is its directory in src/.

import { readdirSync, readFileSync } from "node:fs";
import { join, posix, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";

const wireLibraries = ["@bufbuild/protobuf", "@connectrpc/connect", "@connectrpc/connect-node"];

// What each layer may import besides itself, Node's own modules and, for one that is a part
// or an adapter, its guard. An adapter's own library goes in its `packages`, and nowhere
// else. `test` is what tests may import on top.
const rules = {
  core: {},
  guard: { layers: ["core"] },
  browser: { layers: ["core"], test: ["bff", "client", "wiretest"] }, // /browser, and what browsers get for the others
  gen: { packages: wireLibraries },
  wire: { layers: ["core", "gen"], packages: wireLibraries, test: ["wiretest"] },
  runtime: { layers: ["core", "wire"], test: ["wiretest"] },
  client: { layers: ["core", "wire"], test: ["wiretest"] },
  openresponses: { layers: ["core"], entries: ["runtime"], test: ["runtimetest", "openresponsestest"] },
  acp: { layers: ["core"], entries: ["runtime"], packages: ["@agentclientprotocol/sdk"], test: ["runtimetest"] },
  bff: { layers: ["core"], entries: ["client"], test: ["wiretest"] },
  // Stand-ins for botcore, for tests.
  wiretest: { layers: ["core", "gen", "wire"], packages: wireLibraries },
  runtimetest: { layers: ["core", "wire"], entries: ["runtime", "wiretest"] },
  openresponsestest: { layers: ["core"] }, // a scripted model endpoint, for tests
  conformance: { packages: ["@botcore/sdk"] }, // the runner for ../conformance
  // Tests that start programs. They use the package as an app would, and the schema.
  e2e: { layers: ["gen"], entries: ["openresponsestest"], packages: ["@botcore/sdk", "esbuild", "pg", ...wireLibraries] },
};

const guarded = ["runtime", "runtimetest", "openresponses", "acp", "client", "bff"];
const importing = /^\s*(?:import|export)\s(?:[^"';]*?\sfrom\s+)?"([^"]+)"|\bimport\(\s*"([^"]+)"\s*\)/gm;

/** Returns what breaks the rules in files, which has the code by path in src/. */
export function check(files) {
  return Object.entries(files).flatMap(([file, code]) => checkFile(file, code));
}

function checkFile(file, code) {
  const problems = [];
  const name = `src/${file}`;
  const [layer] = file.split("/");
  const rule = rules[layer];
  if (!rule) {
    return [`${name}: src/${layer} has no rule in scripts/layers.mjs`];
  }
  const extra = file.endsWith(".test.ts") ? (rule.test ?? []) : [];
  const imports = [...code.matchAll(importing)].map((m) => m[1] ?? m[2]);
  for (const spec of imports) {
    const refuse = (why) => problems.push(`${name}: imports ${spec}: ${why}`);
    if (spec.startsWith("node:")) {
      // Only the tests of /browser run on a server.
      if (layer === "browser" && !file.endsWith(".test.ts")) refuse("a browser doesn't have it");
      continue;
    }
    if (!spec.startsWith(".")) {
      const pkg = spec.split("/").slice(0, spec.startsWith("@") ? 2 : 1).join("/");
      if (!rule.packages?.includes(pkg)) refuse(`${layer} may not use this package`);
      continue;
    }
    const [target, ...rest] = posix.join(posix.dirname(file), spec).split("/");
    if (target === layer) continue;
    if (target === "guard" && guarded.includes(layer) && rest.join("/") === `${layer}.js`) continue;
    if (rule.layers?.includes(target)) continue;
    if (![...(rule.entries ?? []), ...extra].includes(target)) refuse(`${layer} may not import ${target}`);
    else if (rest.join("/") !== "index.js") refuse(`only the public API of ${target} may be used`);
  }
  if (guarded.includes(layer) && file === `${layer}/index.ts` && imports[0] !== `../guard/${layer}.js`) {
    problems.push(`${name}: the first import has to be ../guard/${layer}.js, so that a browser gets a clear error`);
  }
  return problems;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const src = fileURLToPath(new URL("../src", import.meta.url));
  const files = {};
  for (const f of readdirSync(src, { recursive: true, withFileTypes: true })) {
    const path = join(f.parentPath, f.name);
    if (f.isFile() && f.name.endsWith(".ts")) files[relative(src, path).split(sep).join("/")] = readFileSync(path, "utf8");
  }
  const problems = check(files);
  for (const p of problems) console.error(p);
  if (problems.length > 0) process.exit(1);
  console.log(`layers: ${Object.keys(files).length} files of the TypeScript SDK keep the rules`);
}
