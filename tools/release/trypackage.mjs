// Installs the two packed packages in an empty project, as a user does, runs the botcore of
// @botcore/cli and loads @botcore/sdk. The binary is fetched from the release, or from the
// directory in BOTCORE_TEST_CLI_RELEASE.
//
// Usage: node trypackage.mjs <directory with the packages> <version, such as v0.1.0> <commit>

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import { filesOf } from "./npm.mjs";
import { checkStamp } from "./stamp.mjs";
import { versionOf } from "./tag.mjs";
import { tryTelemetry } from "./trytelemetry.mjs";

const [packages, version, commit] = process.argv.slice(2);
const packed = (name) => resolve(packages, `botcore-${name}-${versionOf(version)}.tgz`);
const project = mkdtempSync(join(tmpdir(), "botcore-try-"));
try {
  writeFileSync(join(project, "package.json"), `{ "private": true }\n`);
  execFileSync("npm", ["install", packed("sdk")], { cwd: project, stdio: "inherit" });
  execFileSync("npm", ["install", "--save-dev", packed("cli")], { cwd: project, stdio: "inherit" });
  // npm unpacked them with its own reader.
  for (const name of ["sdk", "cli"]) {
    for (const [file, content] of filesOf(readFileSync(packed(name)))) {
      assert.ok(readFileSync(join(project, "node_modules", "@botcore", name, file)).equals(content), `npm unpacked another ${file} of @botcore/${name}`);
    }
  }
  checkStamp(execFileSync("npx", ["botcore", "version", "--json"], { cwd: project, encoding: "utf8" }), version, commit);
  const load = `for (const part of ["runtime", "client", "testing"]) await import("@botcore/sdk/" + part);`;
  execFileSync(process.execPath, ["--input-type=module", "-e", load], { cwd: project, stdio: "inherit" });
} finally {
  rmSync(project, { recursive: true, force: true });
}
tryTelemetry(packed("sdk"));
console.log(`the packages of ${version} work`);
