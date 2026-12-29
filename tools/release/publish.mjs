// Publishes what the other jobs of a release have built and tried. Every step can be repeated: what
// is public already is checked and left alone. What becomes `latest` is decided by each step when
// it publishes, from the releases that are public at that moment, because a step can run days after
// the ones before it.
//
// Usage: node publish.mjs before                 before anything is public
//        node publish.mjs github <directory>     the GitHub release, with the archives
//        node publish.mjs image <OCI archive>    the image
//        node publish.mjs operator-image <OCI archive>    the image of the Kubernetes operator
//        node publish.mjs chart <directory>      the Helm chart
//        node publish.mjs agent-host-image <OCI archive>    the image of the agent hosts
//        node publish.mjs agent-hosts-chart <directory>     the Helm chart of the agent hosts
//        node publish.mjs npm <directory>        the npm packages
//        node publish.mjs digest <path>          prints what DIGEST has to be for these files
//
// The two for the agent hosts refuse as long as their awman is too old, see awman.mjs.
//
// The steps with files take DIGEST from the environment too, which the job that made the files hands
// over beside them. Every job of a run can replace the files that another one left for the next.
//
// It takes VERSION, COMMIT and GITHUB_REPOSITORY from the environment, and uses gh, skopeo, helm and
// npm, which find their credentials there by themselves. It needs no package of npm.

import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";

import { archives, unpack } from "../../npm/cli/lib/binary.js";
import { here, tooOld } from "./awman.mjs";
import { complete, parseSums, publishable } from "./npm.mjs";
import { isLatest, versionOf } from "./tag.mjs";

/** Runs a program to its end, and doesn't mind how it ended. */
function start(command, ...args) {
  const { status, stdout, stderr, error } = spawnSync(command, args, { encoding: "utf8", maxBuffer: 64 << 20 });
  if (error) throw error;
  return { ok: status === 0, stdout, stderr };
}

const sleep = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);

/** The steps for one version. `run`, `wait` and `awman` stand for start, sleep and the pinned version in tests. */
export function publisher({ version, commit, repository, token, run = start, wait = sleep, say = console.log, awman = here().version }) {
  const number = versionOf(version);
  const must = (...command) => {
    const { ok, stdout, stderr } = run(...command);
    if (!ok) throw new Error(`${command.slice(0, 3).join(" ")} failed: ${stderr.trim() || stdout.trim()}`);
    return stdout;
  };

  // The whole list, and not one release by its tag: gh fails in the same way if a release isn't
  // there and if it couldn't ask. Drafts are only in it for a token that may write.
  const releases = () => JSON.parse(must("gh", "api", "--paginate", "--slurp", `repos/${repository}/releases?per_page=100`)).flat();

  /** Whether this version has a release that everybody can see. */
  const released = () => releases().some((r) => r.tag_name === version && !r.draft);

  /** Whether this version is, among those that are public, what everybody should get. */
  const latest = () => isLatest(version, releases().filter((r) => !r.draft && !r.prerelease).map((r) => r.tag_name));

  /** The versions of a package on npm, none if there is no such package. */
  const onNPM = (name) => {
    const { ok, stdout, stderr } = run("npm", "view", `@botcore/${name}`, "versions", "--json", "--prefer-online");
    if (ok) return [JSON.parse(stdout)].flat();
    if (/\bE404\b/.test(stdout + stderr)) return [];
    throw new Error(`can't ask npm for @botcore/${name}: ${stderr.trim() || stdout.trim()}`);
  };

  /**
   * Fails if the version of a package on npm isn't, byte for byte, the tar in `ours`. Only the
   * compression may differ, which changes with Node. npm can take a while to show what is new.
   */
  const checkOnNPM = (name, ours) => {
    const spec = `@botcore/${name}@${number}`;
    for (let tries = 1; ; tries++) {
      const dir = mkdtempSync(join(tmpdir(), "botcore-npm-"));
      try {
        const { ok, stdout, stderr } = run("npm", "pack", spec, "--ignore-scripts", "--prefer-online", "--pack-destination", dir);
        if (ok) {
          const [file] = readdirSync(dir);
          if (gunzipSync(readFileSync(join(dir, file))).equals(gunzipSync(ours))) return;
          throw new Error(`${spec} on npm is not what this release makes. Find out who published it, and take a new version`);
        }
        if (!/\b(E404|ETARGET)\b/.test(stdout + stderr)) throw new Error(`can't get ${spec} from npm: ${stderr.trim() || stdout.trim()}`);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
      if (tries === 30) throw new Error(`npm took ${spec}, but doesn't show it after 5 minutes. Run this job again`);
      wait(10_000);
    }
  };

  /** What npm must not be given, for a package with those versions. */
  const refusal = (name, versions, tag) => {
    if (versions.length > 0 || tag === "latest") return undefined;
    return `@botcore/${name} isn't on npm yet, and npm makes the first version of a package \`latest\`, whatever it is told. Release one that everybody may get first, such as v0.1.0`;
  };

  /**
   * Whether the registry has no such thing. It forbids it too for a name that nobody has pushed. If
   * it means it, then the push fails as well: who may write may read.
   */
  const missing = (stderr) => /manifest unknown|name unknown|\bdenied\b|registry 403/i.test(stderr);

  /**
   * What GitHub says that a draft lacks, if anything. A download can't tell: gh fails for a release
   * without files as it does without a network.
   */
  const unfinished = ({ assets }) => {
    const there = assets.filter((a) => a.state === "uploaded").map((a) => a.name);
    const missing = ["checksums.txt", ...archives].filter((name) => !there.includes(name));
    return missing.length > 0 ? new Error(`it has no ${missing.join(", ")}`) : undefined;
  };

  /** The files of this version's release, in a directory of their own that use gets. */
  const downloaded = (use, ...only) => {
    const dir = mkdtempSync(join(tmpdir(), "botcore-release-"));
    try {
      must("gh", "release", "download", version, "--repo", repository, ...only, "--dir", dir);
      return use(dir);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  };

  /** Fails for what the registry must not get, because this version has no public release. */
  const checkReleased = (what) => {
    // The job can run again long after the one that made the release, which may be gone since.
    if (!released()) throw new Error(`the release ${version} isn't public, so its ${what} isn't pushed either`);
  };

  /** Pushes an image under this version, unless it is there, and as `latest` if it is that. */
  const push = (image, archive) => {
    checkReleased("image");
    const there = run("skopeo", "inspect", "--config", `${image}:${number}`);
    if (there.ok) {
      const revision = JSON.parse(there.stdout).config?.Labels?.["org.opencontainers.image.revision"];
      if (revision !== commit) throw new Error(`${image}:${number} is there already, from the commit ${revision}`);
      say(`The image ${number} is there already.`);
    } else if (missing(there.stderr)) {
      must("skopeo", "copy", "--all", "--preserve-digests", `oci-archive:${archive}`, `${image}:${number}`);
      say(`The image ${number} is public.`);
    } else {
      throw new Error(`can't ask for ${image}:${number}: ${there.stderr.trim()}`);
    }
    if (latest()) {
      must("skopeo", "copy", "--all", "--preserve-digests", `${image}:${number}`, `${image}:latest`);
      say(`It is \`latest\`.`);
    }
  };

  /** Pushes a chart under this version, unless it is there. */
  const pushChart = (chart, dir) => {
    checkReleased("chart");
    const charts = `ghcr.io/${repository.toLowerCase().split("/")[0]}/charts`;
    const there = run("skopeo", "inspect", "--raw", `docker://${charts}/${chart}:${number}`);
    if (there.ok) {
      const revision = JSON.parse(there.stdout).annotations?.["org.opencontainers.image.revision"];
      if (revision !== commit) throw new Error(`the chart ${chart} ${number} is there already, from the commit ${revision}`);
      say(`The chart ${chart} ${number} is there already.`);
    } else if (missing(there.stderr)) {
      must("helm", "push", join(dir, `${chart}-${number}.tgz`), `oci://${charts}`);
      say(`The chart ${chart} ${number} is public.`);
    } else {
      throw new Error(`can't ask for the chart ${chart} ${number}: ${there.stderr.trim()}`);
    }
    // Helm takes the highest version by itself, so there is no `latest`.
  };

  /** Fails for the agent hosts while their awman is too old. The workflow leaves these steps out then. */
  const checkAwman = () => {
    const why = tooOld(awman);
    if (why) throw new Error(why);
  };

  return {
    before() {
      const found = ["sdk", "cli"].map((name) => {
        const versions = onNPM(name);
        // An earlier run publishes there only once the release is public. If it did, the npm step
        // compares what is there.
        if (versions.includes(number) && !released()) {
          return `@botcore/${name} ${number} is on npm, but the release ${version} isn't public. Take a new version, unless an earlier run published it: aspec/devops/cicd.md says what to do then`;
        }
        return version.includes("-") ? refusal(name, versions, "next") : undefined;
      });
      if (found.some(Boolean)) throw new Error(found.filter(Boolean).join("\n"));
    },

    github(dir) {
      checkFiles(dir, commit);
      const mine = releases().filter((r) => r.tag_name === version);
      if (mine.some((r) => !r.draft)) {
        // Perhaps with other bytes than this build, as after a fix release of Go. npm gets the
        // checksums of what is public.
        downloaded((there) => checkFiles(there, commit));
        say(`The release ${version} is public already, and complete.`);
        return;
      }
      if (mine.length > 1) throw new Error(`there are ${mine.length} drafts for ${version}. Delete all but one`);
      if (mine.length === 1) {
        // An earlier run got this far, or somebody deleted the tag of a public release, which makes
        // it a draft. Its files may be known by their checksums, so they stay if they are right. Only
        // a look at them says that they aren't: if they can't be fetched, this job fails.
        const wrong = unfinished(mine[0]) ?? downloaded((there) => attempt(() => checkFiles(there, commit)));
        if (!wrong) {
          say(`There is a complete draft for ${version}.`);
        } else {
          say(`Replacing the draft for ${version}: ${wrong.message}`);
          must("gh", "api", "--method", "DELETE", `repos/${repository}/releases/${mine[0].id}`);
          mine.length = 0;
        }
      }
      if (mine.length === 0) {
        must("gh", "release", "create", version, "--repo", repository, "--verify-tag", "--draft", "--title", version, "--generate-notes",
          `--prerelease=${version.includes("-")}`, ...readdirSync(dir).map((name) => join(dir, name)));
      }
      // Nobody has seen it before this.
      must("gh", "release", "edit", version, "--repo", repository, "--draft=false", `--latest=${latest()}`);
      say(`The release ${version} is public.`);
    },

    image(archive) {
      push(`docker://ghcr.io/${repository.toLowerCase()}`, archive);
    },

    "operator-image"(archive) {
      push(`docker://ghcr.io/${repository.toLowerCase()}-operator`, archive);
    },

    "agent-host-image"(archive) {
      checkAwman();
      push(`docker://ghcr.io/${repository.toLowerCase()}-agent-host`, archive);
    },

    chart(dir) {
      pushChart("botcore", dir);
    },

    "agent-hosts-chart"(dir) {
      checkAwman();
      pushChart("botcore-agent-hosts", dir);
    },

    npm(dir) {
      if (!token) {
        say("::warning::The environment `release` has no secret NPM_TOKEN, so nothing was published on npm. Add it and run this job again.");
        return;
      }
      // A fix for an older version must not become what everybody gets.
      const tag = version.includes("-") ? "next" : latest() ? "latest" : "previous";
      const sums = downloaded((there) => complete(parseSums(readFileSync(join(there, "checksums.txt"), "utf8"))), "--pattern", "checksums.txt");
      // Both are looked at before one is published. What was handed over is never published itself.
      const ours = ["sdk", "cli"].map((name) => [name, publishable(name, readFileSync(join(dir, `botcore-${name}-${number}.tgz`)), number, sums)]);
      const made = mkdtempSync(join(tmpdir(), "botcore-publish-"));
      try {
        for (const [name, packed] of ours) {
          const versions = onNPM(name);
          if (versions.includes(number)) {
            // From an earlier run, or from somebody else: only the content tells.
            checkOnNPM(name, packed);
            say(`@botcore/${name} ${number} is on npm already, and is the same.`);
            continue;
          }
          const refused = refusal(name, versions, tag);
          if (refused) throw new Error(refused);
          const file = join(made, `botcore-${name}-${number}.tgz`);
          writeFileSync(file, packed);
          must("npm", "publish", file, "--ignore-scripts", "--access", "public", "--tag", tag);
          checkOnNPM(name, packed);
          say(`@botcore/${name} ${number} is on npm, as \`${tag}\`.`);
        }
      } finally {
        rmSync(made, { recursive: true, force: true });
      }
    },
  };
}

/** Fails if a directory isn't exactly the files of a release, built from that commit. */
export function checkFiles(dir, commit) {
  const sums = complete(parseSums(readFileSync(join(dir, "checksums.txt"), "utf8")));
  const names = readdirSync(dir).filter((name) => name !== "checksums.txt");
  const more = names.filter((name) => !Object.hasOwn(sums, name));
  if (more.length > 0) throw new Error(`${more.join(", ")} is no file of a release`);
  for (const [name, sum] of Object.entries(sums)) {
    if (!names.includes(name)) throw new Error(`${name} is missing`);
    const packed = readFileSync(join(dir, name));
    if (createHash("sha256").update(packed).digest("hex") !== sum) throw new Error(`${name} doesn't have the checksum in checksums.txt`);
    // It is in the binary as text, which also works for one that can't run here.
    if (!unpack(packed, name.includes("windows") ? "botcore.exe" : "botcore").includes(commit)) throw new Error(`${name} is not from the commit ${commit}`);
  }
}

/** The SHA-256 of a file, or of the names and SHA-256 of all files in a directory. */
export function digestOf(path) {
  const sha = (data) => createHash("sha256").update(data).digest("hex");
  if (!statSync(path).isDirectory()) return sha(readFileSync(path));
  return sha(readdirSync(path).sort().map((name) => `${sha(readFileSync(join(path, name)))}  ${name}\n`).join(""));
}

/** Fails if files aren't those that the job before this one made. */
export function checkDigest(path, digest) {
  if (!/^[0-9a-f]{64}$/.test(digest ?? "")) throw new Error("it needs DIGEST, from the job that made the files");
  const got = digestOf(path);
  if (got !== digest) throw new Error(`${basename(path)} is not what the job before made: its digest is ${got}, not ${digest}`);
}

function attempt(what) {
  try {
    what();
    return undefined;
  } catch (err) {
    return err;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [step, from] = process.argv.slice(2);
  const { VERSION: version, COMMIT: commit, GITHUB_REPOSITORY: repository, NODE_AUTH_TOKEN: token, DIGEST: digest } = process.env;
  try {
    if (step === "digest") {
      console.log(digestOf(from));
      process.exit();
    }
    if (!["before", "github", "image", "operator-image", "chart", "agent-host-image", "agent-hosts-chart", "npm"].includes(step)) throw new Error(`there is no step ${step}`);
    if (!/^[0-9a-f]{40}$/.test(commit ?? "") || !repository) throw new Error("it needs COMMIT and GITHUB_REPOSITORY");
    if (step !== "before") checkDigest(from, digest);
    publisher({ version, commit, repository, token })[step](from);
  } catch (err) {
    for (const line of err.message.split("\n")) console.error(`::error::${line}`);
    process.exitCode = 1;
  }
}
