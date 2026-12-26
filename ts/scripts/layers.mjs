// Checks the layers of the SDK, as aspec/architecture/grand-architecture.md has them, from
// each file's real imports, tests included. The name of a layer is its directory in src/.

import { readdirSync, readFileSync } from "node:fs";
import { join, posix, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { shownBy } from "./exports.mjs";

// Only the API. A program brings the SDK of OpenTelemetry, and so do tests.
const telemetry = "@opentelemetry/api";
// The one file in what a program gets that calls a provider, which it guards. See its head.
const telemetryFile = "wire/telemetry.ts";
const telemetrySDK = ["@opentelemetry/context-async-hooks", "@opentelemetry/exporter-metrics-otlp-proto", "@opentelemetry/exporter-trace-otlp-proto", "@opentelemetry/sdk-metrics", "@opentelemetry/sdk-trace"];
const wireLibraries = ["@bufbuild/protobuf", "@connectrpc/connect", "@connectrpc/connect-node"];

// What each layer may import besides itself, Node's own modules and, for one that is a part
// or an adapter, its guard. An adapter's own library goes in its `packages`, and nowhere
// else. `files` are single files of another layer that it may import. `test` is what tests may import on top, and `testPackages` which libraries.
// `passesOn` is whose names it may export, as they are or in a type or a value made of them.
// Without it, that is nobody's: an importer of the layer would get at a layer that it may not
// import itself.
const rules = {
  core: {},
  guard: { layers: ["core"] },
  browser: { layers: ["core"], passesOn: ["core"], test: ["bff", "client", "wiretest"] }, // /browser, and what browsers get for the others
  gen: { packages: wireLibraries, passesOn: ["@bufbuild/protobuf"] }, // each generated type is made of one of its
  // The parts take a program's providers in their configuration, so they need the names of those types.
  wire: { layers: ["core", "gen"], packages: [...wireLibraries, telemetry], passesOn: [telemetry], test: ["wiretest"] },
  runtime: { layers: ["core", "wire"], passesOn: ["core"], test: ["wiretest"], testPackages: [telemetry, ...telemetrySDK] },
  client: { layers: ["core", "wire"], passesOn: ["core"], test: ["wiretest"], testPackages: [telemetry, ...telemetrySDK] },
  openresponses: { layers: ["core"], entries: ["runtime"], test: ["runtimetest", "openresponsestest"], testPackages: [telemetry, ...telemetrySDK] },
  acp: { layers: ["core"], entries: ["runtime"], packages: ["@agentclientprotocol/sdk"], test: ["runtimetest"] },
  bff: { layers: ["core"], files: [telemetryFile], entries: ["client"], passesOn: ["core", "client"], test: ["wiretest"], testPackages: [telemetry, ...telemetrySDK] },
  // Stand-ins for botcore, for tests.
  wiretest: { layers: ["core", "gen", "wire"], packages: [...wireLibraries, telemetry] },
  runtimetest: { layers: ["core", "wire"], entries: ["runtime", "wiretest"], passesOn: ["core", "runtime"] },
  testing: {}, // starts the botcore binary for the tests of a program
  openresponsestest: { layers: ["core"] }, // a scripted model endpoint, for tests
  conformance: { packages: ["@botcore/sdk", telemetry, ...telemetrySDK] }, // the runner for ../conformance
  // Tests that start programs. They use the package as an app would, and the schema.
  e2e: { layers: ["gen"], entries: ["openresponsestest"], packages: ["@botcore/sdk", "esbuild", "pg", ...wireLibraries] },
};

const guarded = ["runtime", "runtimetest", "testing", "openresponses", "acp", "client", "bff"];

// Every way to name another module, whatever its quotes: `import`, `import type`, `export … from`,
// `import()`, also in a type, and `require()`. A match in a comment or a string counts too: it is
// better to complain about too much here than to miss something.
const quoted = String.raw`(?<quote>["'\`])(?<spec>[^"'\`$\n]+)\k<quote>`;
const comment = String.raw`/\*[^*]*(?:\*(?!/)[^*]*)*\*/|//[^\n]*\n`;
const gap = `(?:${comment}|\\s)*`;
// What can be between `import` and `from`. A name can be a string there.
const names = String.raw`(?:[^"'\`;()=/]|${comment}|(?:"[^"\n]*"|'[^'\n]*')\s*(?:as\b|[,}]))*?`;
const importing = [
  new RegExp(String.raw`(?:^|[;}])\s*(?<word>import|export)\b(?:(?<names>${names})\bfrom\b)?${gap}${quoted}`, "gm"),
  new RegExp(String.raw`\b(?:import|require(?:\.resolve)?)${gap}\(${gap}${quoted}`, "g"),
];
// An `import()` or `require()` of something that isn't written there.
const unknown = new RegExp(String.raw`\b(?:import|require)\s*\((?!${gap}(?:["']|\`[^\`$]*\`))`, "g");

/** The modules that code imports, in their order. */
function importsOf(code) {
  const found = importing.flatMap((pattern) => [...code.matchAll(pattern)].map((m) => ({ at: m.index, spec: m.groups.spec })));
  return found.sort((a, b) => a.at - b.at).map(({ spec }) => spec);
}

/** The modules whose names code exports, as they are or in a type or a value made of them. */
function passedOnBy(code) {
  const { names, modules } = shownBy(code);
  const from = new Map(); // the module by the name that it has in this file
  for (const { groups } of code.matchAll(importing[0])) {
    if (groups.word === "export") modules.push(groups.spec);
    else for (const name of namesIn(groups.names ?? "")) from.set(name.at(-1), groups.spec);
  }
  return [...new Set([...modules, ...names.flatMap((name) => from.get(name) ?? [])])];
}

/** The names in an import: each by itself, or as [there, here]. */
function namesIn(text) {
  const plain = text.replace(new RegExp(comment, "g"), " ").replace(/^\s*type\s+(?!,|from\b|$)/, "");
  return plain
    .split(/[{},]/)
    .map((part) => part.trim().replace(/^type\s+(?!as\s+\w+$)/, "").split(/\s+as\s+/))
    .filter(([name]) => name);
}

/** The npm package of a module that isn't a file. */
function packageOf(spec) {
  return spec.split("/").slice(0, spec.startsWith("@") ? 2 : 1).join("/");
}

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
  const libraries = [...(rule.packages ?? []), ...(file.endsWith(".test.ts") ? (rule.testPackages ?? []) : [])];
  const imports = importsOf(code);
  const refused = new Set();
  if (!file.endsWith(".test.ts") && unknown.test(code)) {
    problems.push(`${name}: imports a module whose name is not written there, so its layer can't be checked`);
  }
  unknown.lastIndex = 0;
  for (const spec of imports) {
    const refuse = (why) => {
      refused.add(spec);
      problems.push(`${name}: imports ${spec}: ${why}`);
    };
    if (spec.startsWith("node:")) {
      // Only the tests of /browser run on a server.
      if (layer === "browser" && !file.endsWith(".test.ts")) refuse("a browser doesn't have it");
      continue;
    }
    if (!spec.startsWith(".")) {
      const pkg = packageOf(spec);
      if (!libraries.includes(pkg)) refuse(`${layer} may not use this package`);
      else if (pkg === telemetry && layer === "wire" && file !== telemetryFile && !file.endsWith(".test.ts")) refuse(`only ${telemetryFile} may use this package`);
      continue;
    }
    const [target, ...rest] = posix.join(posix.dirname(file), spec).split("/");
    if (target === layer) continue;
    if (target === "guard" && guarded.includes(layer) && rest.join("/") === `${layer}.js`) continue;
    if (rule.layers?.includes(target)) continue;
    if (rule.files?.includes([target, ...rest].join("/").replace(/\.js$/, ".ts"))) continue;
    if (![...(rule.entries ?? []), ...extra].includes(target)) refuse(`${layer} may not import ${target}`);
    else if (rest.join("/") !== "index.js") refuse(`only the public API of ${target} may be used`);
  }
  for (const spec of passedOnBy(code)) {
    if (spec.startsWith("node:") || refused.has(spec)) continue;
    const target = spec.startsWith(".") ? posix.join(posix.dirname(file), spec).split("/")[0] : packageOf(spec);
    if (target === layer || rule.passesOn?.includes(target)) continue;
    const may = rule.passesOn ? `only ${rule.passesOn.join(" and ")}` : "no other layer";
    problems.push(`${name}: passes on names of ${spec}: ${layer} may pass on ${may}`);
  }
  if (guarded.includes(layer) && file === `${layer}/index.ts` && imports[0] !== `../guard/${layer}.js`) {
    problems.push(`${name}: the first import has to be ../guard/${layer}.js, so that a browser gets a clear error`);
  }
  return problems;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  // Another directory is for the test of this script.
  const src = process.argv[2] ?? fileURLToPath(new URL("../src", import.meta.url));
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
