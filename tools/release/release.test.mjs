import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, test } from "node:test";
import { gunzipSync, gzipSync } from "node:zlib";

import { archives, unpack } from "../../npm/cli/lib/binary.js";
import { here, oldest, pinned, tooOld } from "./awman.mjs";
import { charts, packChart, stamped } from "./chart.mjs";
import { checkPackage, complete, expected, filesOf, parseSums, publishable, repack } from "./npm.mjs";
import { archive, pack } from "./pack.mjs";
import { checkDigest, checkFiles, digestOf, publisher } from "./publish.mjs";
import { checkStamp } from "./stamp.mjs";
import { isLatest, problems, versionOf } from "./tag.mjs";

test("the version of a tag", () => {
  assert.equal(versionOf("v0.1.0"), "0.1.0");
  assert.equal(versionOf("v1.20.3-rc.1"), "1.20.3-rc.1");
  for (const tag of [undefined, "", "0.1.0", "v1", "v1.2", "v01.2.3", "v1.2.3-", "v1.2.3 ", "server/v1.2.3", "v1.2.3+4", "v1.2.3-$(x)"]) {
    assert.throws(() => versionOf(tag), /no version tag/);
  }
});

test("only the highest release is the latest", () => {
  const tags = ["v0.2.0", "v0.10.0", "v1.0.0-rc.1", "sdk/v9.0.0", ""];
  assert.ok(isLatest("v0.10.1", tags) && isLatest("v0.10.0", tags) && isLatest("v1.0.0", tags));
  assert.ok(!isLatest("v0.2.1", tags) && !isLatest("v0.9.9", tags) && !isLatest("v1.0.0-rc.2", tags));
  assert.ok(isLatest("v0.1.0", [""]));
});

test("what has to be right before a release", () => {
  const base = "github.com/prettysmartdev/botcore";
  const sdk = (proto) => `module x\n\nrequire (\n\t${base}/proto ${proto}\n)\n`;
  const server = (proto, sdk) => `module x\n\nrequire (\n\t${base}/proto ${proto}\n\t${base}/sdk ${sdk}\n)\n`;
  const good = {
    files: { sdk: sdk("v0.1.0"), server: server("v0.1.0", "v0.1.0") },
    tagged: { all: ["proto/v0.1.0", "sdk/v0.1.0", "server/v0.1.0", "v0.1.0"], same: ["server/v0.1.0", "v0.1.0"], differs: [] },
    onMain: true,
  };
  assert.deepEqual(problems("v0.1.0", good), []);
  assert.deepEqual(problems("v0.1.0", { ...good, onMain: false }), ["the commit is not on main"]);
  const commit = "v0.0.0-20261224172345-5f1e91fb8ebb";
  assert.deepEqual(problems("v0.1.0", { ...good, files: { ...good.files, server: server(commit, "v0.1.0") } }),
    [`server/go.mod requires proto at ${commit}, not at v0.1.0`]);
  assert.deepEqual(problems("v0.1.0", { ...good, files: { ...good.files, server: server("v0.1.0", commit) } }),
    [`server/go.mod requires sdk at ${commit}, not at v0.1.0`]);
  assert.deepEqual(problems("v0.1.0", { ...good, files: { ...good.files, sdk: sdk(commit) } }), [`sdk/go.mod requires proto at ${commit}, not at v0.1.0`]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, same: ["v0.1.0"] } }), ["the tag server/v0.1.0 is not on this commit"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, differs: ["proto"] } }), ["proto/ is not what proto/v0.1.0 has"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, differs: ["sdk"] } }), ["sdk/ is not what sdk/v0.1.0 has"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, all: [] } }), ["there is no tag proto/v0.1.0", "there is no tag sdk/v0.1.0"]);
});

test("a checksums.txt has nothing that isn't understood", () => {
  const sum = "a".repeat(64);
  assert.deepEqual(parseSums(`${sum}  botcore_linux_amd64.tar.gz\n`), { "botcore_linux_amd64.tar.gz": sum });
  assert.throws(() => parseSums(`${sum.slice(1)}  x\n`), /not a line/);
});

test("a release has the archives that the launcher asks for, and no others", () => {
  const sums = Object.fromEntries(archives.map((name) => [name, "a".repeat(64)]));
  assert.equal(archives.length, 6);
  assert.equal(complete(sums), sums);
  assert.throws(() => complete(parseSums("")), /has no botcore_linux_amd64/);
  const { "botcore_darwin_arm64.tar.gz": _, ...five } = sums;
  assert.throws(() => complete(five), /has no botcore_darwin_arm64\.tar\.gz$/);
  assert.throws(() => complete({ ...sums, "botcore_plan9_amd64.tar.gz": "a" }), /plan9/);
});

test("a binary that doesn't know its version is found", () => {
  checkStamp(`{"version":"v0.1.0","commit":"abc"}`, "v0.1.0", "abc");
  assert.throws(() => checkStamp(`{"version":"devel","commit":"abc"}`, "v0.1.0", "abc"), /its version is "devel"/);
  assert.throws(() => checkStamp(`{"version":"v0.1.0","commit":""}`, "v0.1.0", "abc"), /its commit is ""/);
  assert.throws(() => checkStamp(`{"version":"v0.1.0"}`, "v0.1.0", undefined), /its commit/);
});

// As a dependency, a program with another version of it would get two copies, and the SDK would not
// see the providers that the program sets. trytelemetry.mjs installs the package to see that.
test("the program and the SDK share the API of OpenTelemetry", () => {
  const { dependencies, peerDependencies, peerDependenciesMeta } = JSON.parse(expected("sdk", "0.1.0", {}).get("package.json"));
  assert.ok(peerDependencies["@opentelemetry/api"]);
  assert.equal(dependencies["@opentelemetry/api"], undefined);
  assert.equal(peerDependenciesMeta, undefined);
});

const dir = mkdtempSync(join(tmpdir(), "botcore-release-test-"));
after(() => rmSync(dir, { recursive: true }));
const commit = "c".repeat(40);

/** The files of a release whose binaries are this text. */
function built(name, text) {
  for (const archive of archives) {
    const target = archive.replace(/^botcore_|\.tar\.gz$/g, "");
    mkdirSync(join(dir, name, "bin", target), { recursive: true });
    writeFileSync(join(dir, name, "bin", target, target.startsWith("windows") ? "botcore.exe" : "botcore"), text);
  }
  pack(join(dir, name, "bin"), join(dir, name, "release"));
  return join(dir, name, "release");
}

/**
 * Stands for GitHub, the registry and npm. `state` has releases, images (the commit by the tag) and
 * versions (by the package on npm, with the tag they got), which the steps change, and `broken`,
 * a command that fails for a reason of its own. `did` has what was changed.
 */
function world(state) {
  const did = [];
  const of = (tag) => state.releases.filter((r) => r.tag_name === tag);
  const good = (stdout = "") => ({ ok: true, stdout, stderr: "" });
  const bad = (stderr) => ({ ok: false, stdout: "", stderr });
  const run = (command, ...args) => {
    const line = [command, ...args].join(" ");
    if (state.broken?.test(line)) return bad("HTTP 503: try again");
    if (command === "gh" && args.includes("--slurp")) {
      const asset = (name) => ({ name, state: state.uploading === name ? "starter" : "uploaded" });
      return good(JSON.stringify([state.releases.map(({ files, ...r }) => ({ ...r, assets: files ? readdirSync(files).map(asset) : [] })), []]));
    }
    if (command === "gh" && args[1] === "download") {
      const { files } = of(args[2])[0];
      if (!files) return bad("no assets to download");
      if (args.includes("--pattern")) cpSync(join(files, "checksums.txt"), join(args.at(-1), "checksums.txt"));
      else cpSync(files, args.at(-1), { recursive: true });
      return good();
    }
    if (command === "npm" && args[0] === "pack") {
      const [, name, number] = /^@botcore\/(sdk|cli)@(.*)$/.exec(args[1]);
      if (state.slow > 0 || !state.tarballs[args[1]]) {
        state.slow--;
        return bad("npm error code ETARGET");
      }
      writeFileSync(join(args.at(-1), `botcore-${name}-${number}.tgz`), state.tarballs[args[1]]);
      return good();
    }
    if (command === "npm" && args[0] === "view") {
      const versions = Object.keys(state.npm[args[1]] ?? {});
      if (versions.length === 0) return bad("npm error code E404");
      return good(JSON.stringify(versions.length === 1 ? versions[0] : versions));
    }
    const tagOf = (image) => image.slice(image.lastIndexOf(":") + 1);
    if (command === "skopeo" && args[1] === "--raw") {
      const revision = state.charts?.[args[2]];
      return revision ? good(JSON.stringify({ annotations: { "org.opencontainers.image.revision": revision } })) : bad("invalid status code from registry 403 (Forbidden)");
    }
    if (command === "skopeo" && args[0] === "inspect") {
      const revision = state.images[tagOf(args[2])];
      if (revision) return good(JSON.stringify({ config: { Labels: { "org.opencontainers.image.revision": revision } } }));
      return bad(Object.keys(state.images).length > 0 ? "reading manifest: manifest unknown" : "Requesting bearer token: invalid status code from registry 403 (Forbidden)");
    }
    did.push(line);
    if (command === "skopeo") state.images[tagOf(args.at(-1))] = args.at(-2).startsWith("oci-archive:") ? commit : state.images[tagOf(args.at(-2))];
    else if (command === "helm") {
      const [, name, number] = /^([a-z-]+)-(\d.*)\.tgz$/.exec(basename(args[1]));
      (state.charts ??= {})[`${args[2].replace("oci:", "docker:")}/${name}:${number}`] = commit;
    } else if (command === "npm") {
      const [, name, number] = /^botcore-(sdk|cli)-(.*)\.tgz$/.exec(basename(args[1]));
      (state.npm[`@botcore/${name}`] ??= {})[number] = args.at(-1);
      state.tarballs[`@botcore/${name}@${number}`] = state.swapped ?? readFileSync(args[1]);
    } else if (args.includes("DELETE")) state.releases = state.releases.filter((r) => !line.endsWith(`/${r.id}`));
    else if (args[1] === "create") {
      const files = args.filter((a) => /checksums\.txt$/.test(a))[0].slice(0, -"/checksums.txt".length);
      state.releases.push({ id: 99, tag_name: args[2], draft: args.includes("--draft"), prerelease: args.includes("--prerelease=true"), files });
    } else if (args[1] === "edit") {
      const [release] = of(args[2]);
      release.draft = false;
      if (args.includes("--latest=true")) state.latest = args[2];
    } else throw new Error(`unknown: ${line}`);
    return good();
  };
  const at = (version, more) => publisher({ version, commit, repository: "o/r", token: "t", run, wait: () => state.waited++, say: () => {}, ...more });
  return { state, did, at };
}
/** What a package has to have, with a dist for the SDK, and then what change does to it. */
function packageOf(name, version, sums, change = () => {}) {
  const files = expected(name, version, sums);
  if (name === "sdk") files.set("dist/index.js", Buffer.from("export {};\n"));
  change(files);
  return repack(files);
}

const sumsOf = (files) => parseSums(readFileSync(join(files, "checksums.txt"), "utf8"));

/** A directory with the packages of a version, for the release with those files. */
function packed(version, files, change) {
  const to = mkdtempSync(join(dir, "npm-"));
  for (const name of ["sdk", "cli"]) writeFileSync(join(to, `botcore-${name}-${version}.tgz`), packageOf(name, version, sumsOf(files), (f) => change?.(name, f)));
  return to;
}

const empty = (more) => ({ releases: [], images: {}, npm: {}, tarballs: {}, waited: 0, ...more });
const public_ = (tag_name, more) => ({ id: 1, tag_name, draft: false, prerelease: tag_name.includes("-"), ...more });

test("a release publishes everything once, however often it runs", () => {
  const files = built("first", `botcore of ${commit}`);
  const { state, did, at } = world(empty());
  const steps = () => {
    at("v0.1.0").before();
    at("v0.1.0").github(files);
    at("v0.1.0").image("image.tar");
    at("v0.1.0").npm(packed("0.1.0", files));
  };
  steps();
  assert.equal(state.latest, "v0.1.0");
  assert.deepEqual(state.images, { "0.1.0": commit, latest: commit });
  assert.deepEqual(state.npm, { "@botcore/sdk": { "0.1.0": "latest" }, "@botcore/cli": { "0.1.0": "latest" } });
  assert.ok(did.findIndex((l) => l.includes("--draft ")) < did.findIndex((l) => l.includes("--draft=false")));
  const before = did.length;
  steps();
  assert.deepEqual(did.slice(before).map((l) => l.split(" ").slice(0, 2).join(" ")), ["skopeo copy"]); // latest, again
  assert.deepEqual(state.images, { "0.1.0": commit, latest: commit });
});

test("a step that comes after a higher release doesn't take latest from it", () => {
  const files = built("late", `botcore of ${commit}`);
  const { state, at } = world(empty({ npm: { "@botcore/sdk": { "0.2.0": "latest" }, "@botcore/cli": { "0.2.0": "latest" } }, images: { "0.2.0": "other", latest: "other" }, latest: "v0.2.0",
    releases: [public_("v0.2.0"), public_("v0.3.0-rc.1"), { ...public_("v0.9.0"), draft: true }] }));
  at("v0.1.5").github(files);
  at("v0.1.5").image("image.tar");
  at("v0.1.5").npm(packed("0.1.5", files));
  assert.equal(state.latest, "v0.2.0");
  assert.deepEqual(state.images, { "0.2.0": "other", latest: "other", "0.1.5": commit });
  assert.equal(state.npm["@botcore/cli"]["0.1.5"], "previous");
  // Neither a prerelease nor a draft is one that everybody gets.
  state.releases.push(public_("v0.2.1"));
  at("v0.2.1").image("image.tar");
  assert.equal(state.images.latest, commit);
  state.releases.push(public_("v0.4.0-rc.1", { files }));
  at("v0.4.0-rc.1").npm(packed("0.4.0-rc.1", files));
  assert.equal(state.npm["@botcore/sdk"]["0.4.0-rc.1"], "next");
});

test("a release that is public stays as it is, also with other bytes than a new build", () => {
  const files = built("new-go", `botcore with a new Go of ${commit}`);
  const theirs = built("old-go", `botcore of ${commit}`);
  const { did, at } = world(empty({ releases: [public_("v0.1.0", { files: theirs })] }));
  at("v0.1.0").github(files);
  assert.deepEqual(did, []);
  const other = built("moved", `botcore of ${"d".repeat(40)}`);
  assert.throws(() => world(empty({ releases: [public_("v0.1.0", { files: other })] })).at("v0.1.0").github(files), /not from the commit/);
});

test("a complete draft is published, and any other is made again", () => {
  const files = built("again", `botcore new of ${commit}`);
  const theirs = built("draft", `botcore old of ${commit}`);
  const whole = world(empty({ releases: [public_("v0.1.0", { draft: true, files: theirs })] }));
  whole.at("v0.1.0").github(files);
  assert.equal(whole.did.length, 1);
  assert.match(whole.did[0], /--draft=false --latest=true$/);
  // Of another commit, with a file that isn't there completely, with one missing, and with none.
  const again = (draft, more) => {
    const { state, at } = world(empty({ releases: [public_("v0.1.0", { draft: true, files: draft })], ...more }));
    at("v0.1.0").github(files);
    assert.deepEqual(state.releases.map((r) => [r.draft, r.files]), [[false, files]]);
  };
  again(built("draft-moved", `botcore of ${"d".repeat(40)}`));
  again(theirs, { uploading: archives[0] });
  rmSync(join(theirs, archives[0]));
  again(theirs);
  again(undefined);
  const two = world(empty({ releases: [1, 2].map((id) => ({ ...public_("v0.1.0"), id, draft: true })) }));
  assert.throws(() => two.at("v0.1.0").github(files), /2 drafts/);
});

test("a question that fails is not a no", () => {
  const files = built("asked", `botcore of ${commit}`);
  const draft = [public_("v0.1.0", { draft: true, files })];
  const there = [public_("v0.1.0", { files })];
  for (const [broken, step, from, releases = step === "npm" || step === "image" ? there : []] of [[/--slurp/, "github", files], [/release download/, "github", files, draft],
    [/release download/, "github", files, there], [/skopeo inspect/, "image", "x"], [/--slurp/, "image", "x"], [/npm view/, "npm", packed("0.1.0", files)],
    [/release download/, "npm", "x"], [/npm view/, "before"]]) {
    const { state, did, at } = world(empty({ broken, releases }));
    assert.throws(() => at("v0.1.0")[step](from), /503/);
    assert.equal(state.releases, releases, "nothing is deleted");
    assert.ok(!did.some((l) => l.includes("latest") || l.startsWith("npm") || l.startsWith("gh")), did.join("\n"));
  }
});

test("the operator's image is one of its own, with the same rules", () => {
  const files = built("operator", `botcore of ${commit}`);
  const { state, did, at } = world(empty({ releases: [public_("v0.1.0", { files })] }));
  at("v0.1.0")["operator-image"]("operator.tar");
  assert.deepEqual(state.images, { "0.1.0": commit, latest: commit });
  assert.ok(did.length === 2 && did.every((l) => l.startsWith("skopeo copy ") && l.includes(" docker://ghcr.io/o/r-operator:")), did.join("\n"));
  const old = world(empty({ images: { "0.1.0": "other" }, releases: [public_("v0.1.0")] }));
  assert.throws(() => old.at("v0.1.0")["operator-image"]("x"), /from the commit other/);
});

test("the agent hosts are pushed only with an awman that is new enough", () => {
  const { state, did, at } = world(empty({ releases: [public_("v0.1.0")] }));
  const steps = ["agent-host-image", "agent-hosts-chart"];
  for (const step of steps) assert.throws(() => at("v0.1.0", { awman: "v0.15.3" })[step]("x"), /not published: they have awman v0\.15\.3/);
  assert.deepEqual(did, []);
  for (const step of steps) at("v0.1.0", { awman: oldest })[step]("x");
  assert.deepEqual(state.images, { "0.1.0": commit, latest: commit });
  assert.deepEqual(state.charts, { "docker://ghcr.io/o/charts/botcore-agent-hosts:0.1.0": commit });
  assert.ok(did.length === 3 && did.slice(0, 2).every((l) => l.includes(" docker://ghcr.io/o/r-agent-host:")), did.join("\n"));
  const draft = world(empty({ releases: [public_("v0.1.0", { draft: true })] }));
  for (const step of steps) assert.throws(() => draft.at("v0.1.0", { awman: oldest })[step]("x"), /isn't public/);
});

test("which awman is new enough", () => {
  for (const version of ["v0.16.0", "v0.16.1", "v0.16.1-rc.1", "v0.17.0-rc.1", "v0.100.0", "v1.0.0"]) assert.equal(tooOld(version, "v0.16.0"), undefined, version);
  for (const version of ["v0.15.3", "v0.15.99", "v0.16.0-rc.1", "v0.9.0"]) assert.match(tooOld(version, "v0.16.0"), new RegExp(`awman ${version.replaceAll(".", "\\.")}, and need v0\\.16\\.0`));
});

test("the pin of awman is read from the Dockerfile", () => {
  const sum = "0123456789abcdef".repeat(4);
  const good = `FROM x\nARG AWMAN_VERSION=v0.15.3\nARG AWMAN_SHA256=${sum}\nFROM y\nARG AWMAN_VERSION AWMAN_SHA256\n`;
  assert.deepEqual(pinned(good), { version: "v0.15.3", sha256: sum });
  for (const text of ["", good.replace("v0.15.3", "main"), good.replace(sum, "0"), `${good}ARG AWMAN_VERSION=v0.16.0\n`]) assert.throws(() => pinned(text), /AWMAN_/);
  assert.match(here().version, /^v/); // the repository's own
});

test("git that can't answer doesn't say no", () => {
  const clone = mkdtempSync(join(dir, "clone-"));
  const git = (...args) => execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", ...args], { cwd: clone, stdio: "pipe" });
  git("init", "--quiet");
  for (const module of ["sdk", "server"]) {
    mkdirSync(join(clone, module));
    writeFileSync(join(clone, module, "go.mod"), "");
  }
  git("add", ".");
  git("commit", "--quiet", "--message", "one");
  const said = () => {
    try {
      execFileSync(process.execPath, [fileURLToPath(new URL("tag.mjs", import.meta.url)), "v0.1.0"], { cwd: clone, stdio: "pipe" });
    } catch (err) {
      return err.stderr.toString();
    }
  };
  // Without origin/main it can't know whether the commit is there.
  assert.match(said(), /origin\/main/);
  assert.doesNotMatch(said(), /not on main/);
  git("update-ref", "refs/remotes/origin/main", "HEAD");
  assert.match(said(), /there is no tag proto\/v0\.1\.0/);
  assert.doesNotMatch(said(), /not on main/);
  git("commit", "--quiet", "--allow-empty", "--message", "two");
  assert.match(said(), /the commit is not on main/);
});

test("an image of the version from another commit is refused", () => {
  const { did, at } = world(empty({ images: { "0.1.0": "other" }, releases: [public_("v0.1.0")] }));
  assert.throws(() => at("v0.1.0").image("x"), /from the commit other/);
  assert.deepEqual(did, []);
});

// A job that is run again days later doesn't run the checks at the beginning again.
test("without its public release a version gets no image and no chart, and latest stays", () => {
  const others = [public_("v0.0.9"), public_("v0.1.0-rc.1")];
  for (const releases of [others, [...others, public_("v0.1.0", { draft: true })]]) {
    for (const images of [{}, { "0.1.0": commit }]) {
      for (const step of ["image", "operator-image", "chart"]) {
        const { did, at } = world(empty({ releases, images }));
        assert.throws(() => at("v0.1.0")[step]("x"), /release v0\.1\.0 isn't public/);
        assert.deepEqual(did, []);
      }
    }
  }
});

test("a chart is pushed once, and one from another commit is refused", () => {
  const { state, did, at } = world(empty({ releases: [public_("v0.1.0")] }));
  at("v0.1.0").chart("charts");
  at("v0.1.0").chart("charts");
  assert.deepEqual(did, [`helm push ${join("charts", "botcore-0.1.0.tgz")} oci://ghcr.io/o/charts`]);
  assert.deepEqual(state.charts, { "docker://ghcr.io/o/charts/botcore:0.1.0": commit });
  state.charts["docker://ghcr.io/o/charts/botcore:0.1.0"] = "other";
  assert.throws(() => at("v0.1.0").chart("charts"), /from the commit other/);
  const broken = world(empty({ broken: /--raw/, releases: [public_("v0.1.0")] }));
  assert.throws(() => broken.at("v0.1.0").chart("charts"), /can't ask/);
  assert.deepEqual(broken.did, []);
});

test("the chart of a release has its version and its commit", () => {
  const packed = packChart("v1.2.3-rc.1", commit);
  assert.deepEqual(packed, packChart("v1.2.3-rc.1", commit));
  const text = unpack(packed, "botcore/Chart.yaml").toString();
  assert.match(text, /^version: 1\.2\.3-rc\.1$/m);
  assert.match(text, /^appVersion: 1\.2\.3-rc\.1$/m);
  assert.match(text, new RegExp(`^  org\\.opencontainers\\.image\\.revision: ${commit}$`, "m"));
  assert.throws(() => unpack(packed, "botcore/ci/plain.yaml"), /has no/);
  assert.throws(() => packChart("v1.2.3", "main"), /commit/);
  assert.throws(() => stamped("version: 1\n", "1.2.3", commit), /appVersion/);
});

test("each chart is packed under its own name", () => {
  assert.deepEqual(charts, ["botcore", "botcore-agent-hosts"]);
  for (const chart of charts) {
    const packed = packChart("v1.2.3", commit, chart);
    assert.match(unpack(packed, `${chart}/Chart.yaml`).toString(), new RegExp(`^name: ${chart}$[^]*^version: 1\\.2\\.3$`, "m"));
    assert.ok(unpack(packed, `${chart}/LICENSE`).length > 0);
  }
});

test("a prerelease can't be the first version on npm", () => {
  const files = built("rc", `botcore of ${commit}`);
  const first = world(empty({ releases: [public_("v0.1.0-rc.1", { files })] }));
  assert.throws(() => first.at("v0.1.0-rc.1").before(), /@botcore\/sdk isn't on npm yet[^]*@botcore\/cli isn't on npm yet/);
  assert.throws(() => first.at("v0.1.0-rc.1").npm(packed("0.1.0-rc.1", files)), /makes the first version/);
  first.at("v0.1.0").before();
  assert.deepEqual(first.did, []);
  world(empty({ npm: { "@botcore/sdk": { "0.1.0": "latest" }, "@botcore/cli": { "0.1.0": "latest" } } })).at("v0.2.0-rc.1").before();
});

test("a version that is on npm without its release is used up", () => {
  for (const taken of [["sdk"], ["cli"], ["sdk", "cli"]]) {
    // Both have an older version, which doesn't matter.
    const npm = Object.fromEntries(["sdk", "cli"].map((name) => [`@botcore/${name}`, { "0.0.9": "latest", ...(taken.includes(name) && { "0.1.0": "latest" }) }]));
    for (const releases of [[], [public_("v0.0.9")], [public_("v0.1.0", { draft: true })]]) {
      assert.throws(() => world(empty({ npm, releases })).at("v0.1.0").before(), (err) => {
        assert.deepEqual(err.message.split("\n").map((line) => /^@botcore\/(\w+) 0\.1\.0 is on npm, .*Take a new version/.exec(line)?.[1]), taken);
        return true;
      });
    }
    world(empty({ npm, releases: [public_("v0.1.0")] })).at("v0.1.0").before();
    world(empty({ npm })).at("v0.1.1").before();
  }
});

test("without a token for npm only npm is left out", () => {
  const { did, at } = world(empty());
  at("v0.1.0", { token: "" }).npm("npm");
  assert.deepEqual(did, []);
});

test("the files of a release are checked one by one", () => {
  const files = built("files", `botcore of ${commit}`);
  checkFiles(files, commit);
  writeFileSync(join(files, "notes.txt"), "");
  assert.throws(() => checkFiles(files, commit), /notes\.txt is no file/);
  rmSync(join(files, "notes.txt"));
  const good = readFileSync(join(files, archives[1]));
  appendFileSync(join(files, archives[1]), "x");
  assert.throws(() => checkFiles(files, commit), /doesn't have the checksum/);
  writeFileSync(join(files, archives[1]), good);
  checkFiles(files, commit);
});

test("nothing goes to npm that the repository and the public release don't make", () => {
  const files = built("public", `botcore of ${commit}`);
  const other = built("other", `another botcore of ${commit}`);
  const refused = (dir, error) => {
    const { did, at } = world(empty({ releases: [public_("v0.1.0", { files })] }));
    assert.throws(() => at("v0.1.0").npm(dir), error);
    assert.deepEqual(did, [], "the other package is not published either");
  };
  refused(packed("0.1.0", other), /@botcore\/cli: checksums\.json is not what/);
  const changed = (which, change) => packed("0.1.0", files, (name, f) => name === which && change(f));
  refused(changed("cli", (f) => f.set("lib/binary.js", Buffer.from("evil()"))), /cli: lib\/binary\.js is not what/);
  refused(changed("cli", (f) => f.set("lib/more.js", Buffer.from("evil()"))), /cli: lib\/more\.js doesn't belong/);
  refused(changed("cli", (f) => f.delete("lib/path.js")), /cli: lib\/path\.js is missing/);
  for (const name of ["sdk", "cli"]) {
    const scripts = (f) => f.set("package.json", Buffer.from(JSON.stringify({ ...JSON.parse(f.get("package.json")), scripts: { postinstall: "evil" } })));
    refused(changed(name, scripts), new RegExp(`${name}: package\\.json is not what`));
  }
  refused(changed("sdk", (f) => f.set("binding.gyp", Buffer.from("{}"))), /sdk: binding\.gyp doesn't belong/);
  for (const file of ["dist/package.json", "dist/node_modules/zod/index.js"]) refused(changed("sdk", (f) => f.set(file, Buffer.from("{}"))), /sdk: dist\/\S+ doesn't belong/);
});

/** Puts the right checksum into the header at a place of a tar. */
function sign(tar, at) {
  tar.write("        ", at + 148);
  const sum = tar.subarray(at, at + 512).reduce((all, byte) => all + byte, 0);
  tar.write(`${sum.toString(8).padStart(6, "0")}\0 `, at + 148);
  return tar;
}

/** Two archives in which npm finds another package.json than one that reads the headers less strictly. */
function crafted(sums) {
  const evil = Buffer.from(JSON.stringify({ name: "@botcore/cli", version: "0.1.0", scripts: { postinstall: "evil" } }));
  const files = [...expected("sdk", "0.1.0", sums)].map(([file, content]) => [`package/${file}`, content, 0o644]);
  // Without the magic of ustar, npm doesn't know the field that has the first part of the name.
  const magic = gunzipSync(archive([...files, ["package/dist/package.json", evil, 0o644]]));
  let at = magic.lastIndexOf("package/dist/package.json");
  magic.fill(0, at, at + 100).write("dist/package.json", at);
  magic.fill(0, at + 257, at + 265).write("package", at + 345);
  sign(magic, at);
  // npm passes over a header with a wrong checksum, and takes what follows for the next one.
  const inner = gunzipSync(archive([["package/package.json", evil, 0o644]])).subarray(0, 1024);
  const sum = gunzipSync(archive([...files, ["package/dist/zz.js", inner, 0o644]]));
  at = sum.indexOf("package/dist/zz.js");
  sum.write("000000\0 ", at + 148);
  return { magic: gzipSync(magic), sum: gzipSync(sum) };
}

test("an archive that npm reads differently is refused", () => {
  const files = built("crafted", `botcore of ${commit}`);
  const { magic, sum } = crafted(sumsOf(files));
  for (const [tgz, error] of [[magic, /not of the format ustar/], [sum, /wrong checksum/]]) {
    const to = packed("0.1.0", files);
    writeFileSync(join(to, "botcore-sdk-0.1.0.tgz"), tgz);
    const { did, at } = world(empty({ releases: [public_("v0.1.0", { files })] }));
    assert.throws(() => at("v0.1.0").npm(to), error);
    assert.deepEqual(did, []);
  }
});

test("what is published has nothing of the archive that came", () => {
  const files = built("anew", `botcore of ${commit}`);
  const to = packed("0.1.0", files);
  // The same files in another order, with other modes and times.
  for (const name of ["sdk", "cli"]) {
    const file = join(to, `botcore-${name}-0.1.0.tgz`);
    writeFileSync(file, archive([...filesOf(readFileSync(file))].reverse().map(([n, content]) => [`package/${n}`, content, 0o4777]), 1));
  }
  const { state, at } = world(empty({ releases: [public_("v0.1.0", { files })] }));
  at("v0.1.0").npm(to);
  for (const name of ["sdk", "cli"]) assert.ok(state.tarballs[`@botcore/${name}@0.1.0`].equals(packageOf(name, "0.1.0", sumsOf(files))));
  assert.throws(() => publishable("sdk", packageOf("sdk", "0.1.1", sumsOf(files)), "0.1.0", sumsOf(files)), /package\.json is not what/);
});

test("what npm has must be what this release makes", () => {
  const files = built("on-npm", `botcore of ${commit}`);
  const releases = [public_("v0.1.0", { files })];
  const mine = packed("0.1.0", files);
  const [sdk, cli] = ["sdk", "cli"].map((name) => packageOf(name, "0.1.0", sumsOf(files)));
  const both = { "@botcore/sdk": { "0.1.0": "latest" }, "@botcore/cli": { "0.1.0": "latest" } };
  // There before this run, with other files.
  const taken = world(empty({ releases, npm: both, tarballs: { "@botcore/sdk@0.1.0": sdk, "@botcore/cli@0.1.0": sdk } }));
  assert.throws(() => taken.at("v0.1.0").npm(mine), /@botcore\/cli@0\.1\.0 on npm is not what this release makes/);
  // The same, compressed by another Node.
  const again = world(empty({ releases, npm: both, tarballs: { "@botcore/sdk@0.1.0": gzipSync(gunzipSync(sdk), { level: 1 }), "@botcore/cli@0.1.0": cli } }));
  again.at("v0.1.0").npm(mine);
  assert.deepEqual([taken.did, again.did], [[], []]);
  // npm has something else after the publish: the second one isn't published.
  const swapped = world(empty({ releases, swapped: cli }));
  assert.throws(() => swapped.at("v0.1.0").npm(mine), /@botcore\/sdk@0\.1\.0 on npm is not/);
  assert.equal(swapped.did.length, 1);
  // It shows a new version late, or never.
  const late = world(empty({ releases, slow: 3 }));
  late.at("v0.1.0").npm(mine);
  assert.equal(late.state.waited, 3);
  assert.throws(() => world(empty({ releases, slow: 1000 })).at("v0.1.0").npm(mine), /doesn't show it/);
  assert.throws(() => world(empty({ releases, broken: /npm pack/ })).at("v0.1.0").npm(mine), /can't get @botcore\/sdk@0\.1\.0/);
});

test("npm and tar unpack what the writer packs, with long names too", () => {
  const files = built("installed", `botcore of ${commit}`);
  const project = mkdtempSync(join(dir, "project-"));
  writeFileSync(join(project, "package.json"), "{}");
  const deep = `lib/${"d".repeat(60)}/${"e".repeat(60)}/file.js`;
  const all = expected("cli", "0.1.0", sumsOf(files)).set(deep, Buffer.from("long"));
  const tgz = join(project, "botcore-cli-0.1.0.tgz");
  writeFileSync(tgz, repack(all));
  assert.deepEqual([...filesOf(readFileSync(tgz)).keys()], [...all.keys()].sort());
  execFileSync("npm", ["install", "--ignore-scripts", "--offline", "--no-audit", tgz], { cwd: project, stdio: "ignore" });
  mkdirSync(join(project, "tar"));
  execFileSync("tar", ["-xzf", tgz, "-C", join(project, "tar")]);
  for (const at of ["node_modules/@botcore/cli", "tar/package"]) {
    const there = readdirSync(join(project, at), { recursive: true, withFileTypes: true }).filter((e) => e.isFile());
    assert.equal(there.length, all.size);
    for (const [file, content] of all) assert.ok(readFileSync(join(project, at, file)).equals(content), `${at}/${file}`);
  }
  // The binary isn't one, but the launcher runs and gets as far as starting it.
  const env = { ...process.env, BOTCORE_TEST_CLI_RELEASE: files };
  assert.throws(() => execFileSync(join(project, "node_modules/.bin/botcore"), { env, stdio: "pipe" }), /BOTCORE_TEST_CLI_RELEASE is set/);
  for (const name of [`${"x".repeat(101)}`, `${"d/".repeat(130)}x`, "package/\u00e9"]) assert.throws(() => archive([[name, Buffer.alloc(0), 0o644]]), /too long|ASCII/);
});

test("a package has one meaning for every reader", () => {
  const sums = Object.fromEntries(archives.map((name) => [name, "a".repeat(64)]));
  const good = packageOf("cli", "0.1.0", sums);
  checkPackage("cli", good, "0.1.0", sums);
  const evil = Buffer.from("{}");
  const entries = [...expected("cli", "0.1.0", sums)].map(([file, content]) => [`package/${file}`, content, 0o644]);
  // npm drops the first part of a name, whatever it is, and takes the last of two files.
  for (const [name, error] of [["package/package.json", /package\.json is there twice/], ["other/package.json", /no name for/], ["package/./package.json", /no name for/],
    ["package/lib/../package.json", /no name for/], ["package//package.json", /no name for/], ["/package.json", /no name for/]]) {
    assert.throws(() => filesOf(archive([...entries, [name, evil, 0o644]])), error, name);
  }
  assert.throws(() => filesOf(gzipSync(Buffer.concat([gunzipSync(good), gunzipSync(good)]))), /more after the last file/);
  const link = gunzipSync(good);
  link.write("2", 156);
  assert.throws(() => filesOf(gzipSync(sign(link, 0))), /no plain file/);
  assert.throws(() => filesOf(archive([...entries, ["package/LIB/path.js", evil, 0o644]])), /LIB\/path\.js is there twice/);
  // A field that goes on behind its end.
  const longer = gunzipSync(good);
  longer.write("\0x", longer.indexOf("package/LICENSE") + "package/LICENSE".length);
  assert.throws(() => filesOf(gzipSync(sign(longer, longer.indexOf("package/LICENSE")))), /behind the end of a field/);
});

test("files that another job replaced are found", () => {
  const files = built("handed", `botcore of ${commit}`);
  const digest = digestOf(files);
  checkDigest(files, digest);
  checkDigest(join(files, archives[0]), digestOf(join(files, archives[0])));
  const other = built("replaced", `another botcore of ${commit}`);
  checkFiles(other, commit); // complete, and right in itself
  assert.throws(() => checkDigest(other, digest), /not what the job before made/);
  for (const none of ["", undefined]) assert.throws(() => checkDigest(files, none), /needs DIGEST/);
});

test("each step that asks or tells GitHub something has the token for it", () => {
  const workflow = readFileSync(new URL("../../.github/workflows/release.yml", import.meta.url), "utf8");
  const steps = workflow.split(/^ {6}- /m).filter((s) => /^ *(?:run: )?node tools\/release\/publish\.mjs /m.test(s));
  assert.ok(steps.length >= 5, `${steps.length} steps`);
  for (const step of steps) assert.match(step, /^ {10}GH_TOKEN: /m, step.split("\n")[0]);
});
