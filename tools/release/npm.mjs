// Makes the npm packages of a release as .tgz files: @botcore/sdk as `npm run build` left it, and
// @botcore/cli with the checksums of the release's binaries. In the repository both are private and
// have no version, so that nobody publishes them from there by mistake.
//
// Usage: node npm.mjs <version, such as v0.1.0> <checksums.txt> <directory for the packages>

import { execFileSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { archives } from "../../npm/cli/lib/binary.js";
import { versionOf } from "./tag.mjs";

const root = fileURLToPath(new URL("../..", import.meta.url));

/** The checksums in a checksums.txt by the name of the file. */
export function parseSums(text) {
  return Object.fromEntries(text.split("\n").filter(Boolean).map((line) => {
    const [, sum, name] = /^([0-9a-f]{64}) [ *](\S+)$/.exec(line) ?? [];
    if (!name) throw new Error(`not a line of a checksums.txt: ${line}`);
    return [name, sum];
  }));
}

/** Returns the checksums of a release, and fails if they aren't those of all its archives. */
export function complete(sums) {
  const missing = archives.filter((name) => !Object.hasOwn(sums, name));
  const unknown = Object.keys(sums).filter((name) => !archives.includes(name));
  if (missing.length > 0) throw new Error(`checksums.txt has no ${missing.join(", ")}`);
  if (unknown.length > 0) throw new Error(`checksums.txt has ${unknown.join(", ")}, which @botcore/cli doesn't know`);
  return sums;
}

export function makePackages(version, sums, to) {
  rmSync(to, { recursive: true, force: true });
  mkdirSync(to, { recursive: true });
  const work = mkdtempSync(join(tmpdir(), "botcore-npm-"));
  try {
    for (const [from, parts, more] of [
      ["ts", ["dist", "README.md"], {}],
      ["npm/cli", ["lib", "README.md"], { "checksums.json": JSON.stringify(sums, null, 2) + "\n" }],
    ]) {
      const dir = join(work, from);
      const { private: _, ...manifest } = JSON.parse(readFileSync(join(root, from, "package.json"), "utf8"));
      for (const part of parts) cpSync(join(root, from, part), join(dir, part), { recursive: true });
      cpSync(join(root, "LICENSE"), join(dir, "LICENSE"));
      for (const [name, text] of Object.entries({ "package.json": JSON.stringify({ ...manifest, version }, null, 2) + "\n", ...more })) {
        writeFileSync(join(dir, name), text);
      }
      // On Windows npm is a script, which only a shell starts.
      execFileSync("npm", ["pack", "--silent", "--pack-destination", `"${resolve(to)}"`], { cwd: dir, stdio: "inherit", shell: true });
    }
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [tag, sums, to] = process.argv.slice(2);
  makePackages(versionOf(tag), complete(parseSums(readFileSync(sums, "utf8"))), to);
}
