import assert from "node:assert/strict";
import { test } from "node:test";

import { parseSums } from "./npm.mjs";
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
