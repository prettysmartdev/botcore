// Checks that a commit can be released under a tag, before anything is published. A release can't
// be taken back: Go's proxy and npm keep what they have seen.
//
// Usage: node tag.mjs <tag>          in a clone with all tags and origin/main
//        node tag.mjs --form <tag>   only whether it has the form of one, to try a build

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const base = "github.com/prettysmartdev/botcore";
const form = /^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z]+(?:\.[0-9A-Za-z]+)*)?$/;

/** The version that a tag names, without the v. */
export function versionOf(tag) {
  if (!form.test(tag ?? "")) throw new Error(`"${tag}" is no version tag such as v0.1.0 or v0.1.0-rc.1`);
  return tag.slice(1);
}

/** Whether none of the releases, given by their tags, is higher than this one. A prerelease is never the latest. */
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
  for (const [module, needs] of [["sdk", ["proto"]], ["server", ["proto", "sdk"]]]) {
    for (const needed of needs) {
      const [, version] = new RegExp(`${base}/${needed} (v\\S+)`).exec(files[module]) ?? [];
      if (version !== tag) found.push(`${module}/go.mod requires ${needed} at ${version}, not at ${tag}`);
    }
  }
  if (!tagged.same.includes(`server/${tag}`)) found.push(`the tag server/${tag} is not on this commit`);
  // These two are tagged before the commit that has the server require them.
  for (const module of ["proto", "sdk"]) {
    if (!tagged.all.includes(`${module}/${tag}`)) found.push(`there is no tag ${module}/${tag}`);
    else if (tagged.differs.includes(module)) found.push(`${module}/ is not what ${module}/${tag} has`);
  }
  return found;
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

/** The answer of a git command that ends with 0 for yes and 1 for no. With anything else it couldn't tell. */
function yes(...args) {
  try {
    git(...args);
    return true;
  } catch (err) {
    if (err.status === 1) return false;
    throw err;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { values, positionals: [tag] } = parseArgs({ options: { form: { type: "boolean" } }, allowPositionals: true });
  versionOf(tag);
  if (values.form) process.exit();
  const all = git("tag", "--list").split("\n");
  const differs = ["proto", "sdk"].filter((m) => all.includes(`${m}/${tag}`) && !yes("diff", "--quiet", `${m}/${tag}`, "HEAD", "--", m));
  const found = problems(tag, {
    files: { sdk: readFileSync("sdk/go.mod", "utf8"), server: readFileSync("server/go.mod", "utf8") },
    tagged: { all, same: git("tag", "--points-at", "HEAD").split("\n"), differs },
    onMain: yes("merge-base", "--is-ancestor", "HEAD", "origin/main"),
  });
  if (found.length > 0) {
    for (const problem of found) console.error(`release: ${problem}`);
    console.error("release: aspec/devops/cicd.md has the steps");
    process.exit(1);
  }
  console.log(`${tag} can be released`);
}
