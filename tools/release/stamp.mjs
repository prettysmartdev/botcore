// Checks that a binary says which version and commit it is. A release whose binaries don't is
// published all the same, and nobody can tell afterwards what they have.
//
// Usage: node stamp.mjs <version, such as v0.1.0> <commit> <command that runs botcore ...>

import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

/** Fails if what `botcore version --json` wrote has another version or commit. */
export function checkStamp(json, version, commit) {
  const got = JSON.parse(json);
  for (const [name, want] of Object.entries({ version, commit })) {
    if (!want || got[name] !== want) throw new Error(`botcore says that its ${name} is ${JSON.stringify(got[name])}, not ${JSON.stringify(want)}`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [version, commit, command, ...args] = process.argv.slice(2);
  checkStamp(execFileSync(command, [...args, "version", "--json"], { encoding: "utf8" }), version, commit);
  console.log(`it is ${version} of ${commit}`);
}
