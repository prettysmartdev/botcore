// The awman in the image of the agent hosts, which Dockerfile.agent-host names, and whether a
// release may have the agent hosts with it.
//
// Usage: node awman.mjs ready      "ready=true" or "ready=false", for $GITHUB_OUTPUT, and why
//        node awman.mjs version    such as v0.15.3
//        node awman.mjs sha256     the checksum of its awman-linux-amd64

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { versionOf } from "./tag.mjs";

/**
 * The oldest awman with which the agent hosts are published. It is the first with awman PR #208
 * (restart recovery and leases): with an older one, each restart of awman ends every turn that
 * runs. Before you raise this, look whether the chart still needs what it does for older ones, such
 * as deleting awman.pid, and run all of `make e2e-agent-hosts` with that awman.
 */
export const oldest = "v0.16.0";

/** The version and the checksum in the text of Dockerfile.agent-host. */
export function pinned(text) {
  const one = (name, form) => {
    const found = [...text.matchAll(new RegExp(`^ARG ${name}=(.*)$`, "gm"))].map((m) => m[1]);
    if (found.length !== 1 || !form.test(found[0])) throw new Error(`Dockerfile.agent-host doesn't have one line ARG ${name}=… with a right value`);
    return found[0];
  };
  return { version: one("AWMAN_VERSION", /^v\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?$/), sha256: one("AWMAN_SHA256", /^[0-9a-f]{64}$/) };
}

/** Why the agent hosts aren't published with this awman, or undefined if they are. */
export function tooOld(version, least = oldest) {
  const parts = (v) => versionOf(v).split("-")[0].split(".").map(Number);
  const [mine, needed] = [parts(version), parts(least)];
  const at = mine.findIndex((n, i) => n !== needed[i]);
  // A prerelease comes before the release that it is for.
  if (at < 0 ? !version.includes("-") : mine[at] > needed[at]) return undefined;
  return `The image and the chart of the agent hosts are not published: they have awman ${version}, and need ${least} or newer, which has awman PR #208 (restart recovery and leases)`;
}

/** What the repository has. */
export const here = () => pinned(readFileSync(new URL("../../Dockerfile.agent-host", import.meta.url), "utf8"));

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [what] = process.argv.slice(2);
  const pin = here();
  if (what === "ready") {
    const why = tooOld(pin.version);
    // Only the first goes to $GITHUB_OUTPUT. GitHub shows the other with the run.
    console.log(`ready=${!why}`);
    if (why) console.error(`::notice::${why}`);
  } else if (what === "version" || what === "sha256") {
    console.log(pin[what]);
  } else {
    console.error("usage: node awman.mjs ready|version|sha256");
    process.exitCode = 1;
  }
}
