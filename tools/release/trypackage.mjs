// Installs a packed @botcore/cli in an empty project, as a user does, and runs its botcore. It
// fetches the binary from the release, or from the directory in BOTCORE_TEST_CLI_RELEASE.
//
// Usage: node trypackage.mjs <directory with the packages> <version, such as v0.1.0> <commit>

import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import { checkStamp } from "./stamp.mjs";
import { versionOf } from "./tag.mjs";

const [packages, version, commit] = process.argv.slice(2);
const project = mkdtempSync(join(tmpdir(), "botcore-try-"));
try {
  writeFileSync(join(project, "package.json"), `{ "private": true }\n`);
  execFileSync("npm", ["install", "--save-dev", resolve(packages, `botcore-cli-${versionOf(version)}.tgz`)], { cwd: project, stdio: "inherit" });
  checkStamp(execFileSync("npx", ["botcore", "version", "--json"], { cwd: project, encoding: "utf8" }), version, commit);
} finally {
  rmSync(project, { recursive: true, force: true });
}
console.log(`@botcore/cli ${version} works`);
