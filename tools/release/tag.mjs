// Checks that a commit can be released under a tag, before anything is published. A release can't
// be taken back: Go's proxy and npm keep what they have seen.
//
// Usage: node tag.mjs <tag>, in a clone with all tags and origin/main
//
// It prints lines for $GITHUB_OUTPUT: version, prerelease, and latest, which is whether no higher
// version was released.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const base = "github.com/prettysmartdev/botcore";
const form = /^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z]+(?:\.[0-9A-Za-z]+)*)?$/;

/** The version that a tag names, without the v. */
export function versionOf(tag) {
  if (!form.test(tag ?? "")) throw new Error(`"${tag}" is no version tag such as v0.1.0 or v0.1.0-rc.1`);
  return tag.slice(1);
}

/** Whether no release among the tags is higher than this one. A prerelease is never the latest. */
export function isLatest(tag, tags) {
  const parts = (t) => form.exec(t).slice(1, 4).map(Number);
  if (tag.includes("-")) return false;
  const mine = parts(tag);
  return tags.filter((t) => form.test(t) && !t.includes("-")).every((t) => {
    const other = parts(t);
    const at = other.findIndex((n, i) => n !== mine[i]);
    return at < 0 || other[at] < mine[at];
  });
}

/** What keeps a commit from being released as tag. files has the go.mod files by module. */
export function problems(tag, { files, tagged, onMain }) {
  const found = [];
  if (!onMain) found.push("the commit is not on main");
  // `go install …/server/cmd/botcore@v…` reads these, so they have to be there and be right.
  for (const module of ["sdk", "server"]) {
    const [, version] = new RegExp(`${base}/proto (v\\S+)`).exec(files[module]) ?? [];
    if (version !== tag) found.push(`${module}/go.mod requires proto at ${version}, not at ${tag}`);
    if (!tagged.same.includes(`${module}/${tag}`)) found.push(`the tag ${module}/${tag} is not on this commit`);
  }
  if (!tagged.all.includes(`proto/${tag}`)) found.push(`there is no tag proto/${tag}`);
  else if (tagged.protoDiffers) found.push(`proto/ is not what proto/${tag} has`);
  return found;
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

function works(...args) {
  try {
    git(...args);
    return true;
  } catch {
    return false;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const tag = process.argv[2];
  const version = versionOf(tag);
  const all = git("tag", "--list").split("\n");
  const proto = all.includes(`proto/${tag}`);
  const found = problems(tag, {
    files: { sdk: readFileSync("sdk/go.mod", "utf8"), server: readFileSync("server/go.mod", "utf8") },
    tagged: { all, same: git("tag", "--points-at", "HEAD").split("\n"), protoDiffers: proto && !works("diff", "--quiet", `proto/${tag}`, "HEAD", "--", "proto") },
    onMain: works("merge-base", "--is-ancestor", "HEAD", "origin/main"),
  });
  if (found.length > 0) {
    for (const problem of found) console.error(`release: ${problem}`);
    console.error("release: aspec/devops/cicd.md has the steps");
    process.exit(1);
  }
  console.log(`version=${version}\nprerelease=${tag.includes("-")}\nlatest=${isLatest(tag, all)}`);
}
