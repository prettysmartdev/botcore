// Makes the npm packages of a release as .tgz files: @botcore/sdk as `npm run build` left it, and
// @botcore/cli with the checksums of the release's binaries. In the repository both are private and
// have no version, so that nobody publishes them from there by mistake.
//
// Usage: node npm.mjs <version, such as v0.1.0> <checksums.txt> <directory for the packages>

import { execFileSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";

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

// The two packages: what is copied into them from their directory in the repository.
const packages = {
  sdk: { from: "ts", parts: ["dist", "README.md"] },
  cli: { from: "npm/cli", parts: ["lib", "README.md"] },
};

/** The files of a package that aren't copies from its directory, as [name, content]. */
function written(name, version, sums) {
  const { private: _, ...manifest } = JSON.parse(readFileSync(join(root, packages[name].from, "package.json"), "utf8"));
  const files = [
    ["package.json", Buffer.from(JSON.stringify({ ...manifest, version }, null, 2) + "\n")],
    ["LICENSE", readFileSync(join(root, "LICENSE"))],
  ];
  if (name === "cli") files.push(["checksums.json", Buffer.from(JSON.stringify(sums, null, 2) + "\n")]);
  return files;
}

/** The files of a .tgz as npm unpacks them. It fails on anything that readers could see differently. */
export function filesOf(packed) {
  const tar = gunzipSync(packed);
  const files = new Map();
  let at = 0;
  for (; at + 512 <= tar.length && tar[at] !== 0; ) {
    const text = (from, length) => tar.toString("latin1", at + from, at + from + length).replace(/\0.*$/s, "");
    const name = [text(345, 155), text(0, 100)].filter(Boolean).join("/");
    if (text(156, 1) !== "0") throw new Error(`${name} is no plain file`);
    if (!/^package\/[\w@.-]+(\/[\w@.-]+)*$/.test(name) || /\/\.\.?(\/|$)/.test(name)) throw new Error(`${name} is no name for a file of a package`);
    const inside = name.slice("package/".length);
    if (files.has(inside)) throw new Error(`${inside} is there twice`);
    const size = text(124, 12).trim();
    const start = at + 512;
    const end = start + parseInt(size, 8);
    if (!/^[0-7]+$/.test(size) || end > tar.length) throw new Error(`the size of ${inside} is wrong`);
    files.set(inside, tar.subarray(start, end));
    at = start + Math.ceil((end - start) / 512) * 512;
  }
  if (tar.subarray(at).some((byte) => byte !== 0)) throw new Error("there is more after the last file");
  return files;
}

/** The files that a package has to have, with their content. The dist of @botcore/sdk isn't among them. */
export function expected(name, version, sums) {
  const right = new Map(written(name, version, sums));
  const { from, parts } = packages[name];
  for (const part of parts.filter((p) => p !== "dist")) {
    const path = join(root, from, part);
    const inside = statSync(path).isDirectory() ? readdirSync(path, { recursive: true }).map((file) => `${part}/${file.replaceAll("\\", "/")}`) : [part];
    for (const file of inside) if (!statSync(join(root, from, file)).isDirectory()) right.set(file, readFileSync(join(root, from, file)));
  }
  return right;
}

/**
 * Fails if a packed package isn't what the repository and those checksums make. The job that packs
 * runs tools from npm, so what it hands over is not taken on trust. Of @botcore/sdk, dist can't be
 * compared, because those tools made it.
 */
export function checkPackage(name, packed, version, sums) {
  const files = filesOf(packed);
  const right = expected(name, version, sums);
  for (const [file, content] of right) {
    if (!files.get(file)?.equals(content)) throw new Error(`@botcore/${name}: ${file} is ${files.has(file) ? "not what it has to be" : "missing"}`);
  }
  for (const file of files.keys()) {
    if (!right.has(file) && !(packages[name].parts.includes("dist") && file.startsWith("dist/"))) throw new Error(`@botcore/${name}: ${file} doesn't belong there`);
  }
}

export function makePackages(version, sums, to) {
  rmSync(to, { recursive: true, force: true });
  mkdirSync(to, { recursive: true });
  const work = mkdtempSync(join(tmpdir(), "botcore-npm-"));
  try {
    for (const [name, { from, parts }] of Object.entries(packages)) {
      const dir = join(work, from);
      for (const part of parts) cpSync(join(root, from, part), join(dir, part), { recursive: true });
      for (const [file, content] of written(name, version, sums)) writeFileSync(join(dir, file), content);
      // On Windows npm is a script, which only a shell starts.
      execFileSync("npm", ["pack", "--silent", "--pack-destination", `"${resolve(to)}"`], { cwd: dir, stdio: "inherit", shell: true });
    }
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [tag, file, to] = process.argv.slice(2);
  const [version, sums] = [versionOf(tag), complete(parseSums(readFileSync(file, "utf8")))];
  makePackages(version, sums, to);
  // publish.mjs does the same. If npm ever packs in another way, it shows here first.
  for (const name of Object.keys(packages)) checkPackage(name, readFileSync(join(to, `botcore-${name}-${version}.tgz`)), version, sums);
}
