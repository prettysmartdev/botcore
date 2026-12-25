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
  const mod = (version) => `module x\n\nrequire (\n\tgithub.com/prettysmartdev/botcore/proto ${version}\n)\n`;
  const good = {
    files: { sdk: mod("v0.1.0"), server: mod("v0.1.0") },
    tagged: { all: ["proto/v0.1.0", "sdk/v0.1.0", "server/v0.1.0", "v0.1.0"], same: ["sdk/v0.1.0", "server/v0.1.0", "v0.1.0"], protoDiffers: false },
    onMain: true,
  };
  assert.deepEqual(problems("v0.1.0", good), []);
  assert.deepEqual(problems("v0.1.0", { ...good, onMain: false }), ["the commit is not on main"]);
  assert.deepEqual(problems("v0.1.0", { ...good, files: { sdk: mod("v0.1.0"), server: mod("v0.0.0-20261224172345-5f1e91fb8ebb") } }),
    ["server/go.mod requires proto at v0.0.0-20261224172345-5f1e91fb8ebb, not at v0.1.0"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, same: ["sdk/v0.1.0"] } }), ["the tag server/v0.1.0 is not on this commit"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, protoDiffers: true } }), ["proto/ is not what proto/v0.1.0 has"]);
  assert.deepEqual(problems("v0.1.0", { ...good, tagged: { ...good.tagged, all: [] } }), ["there is no tag proto/v0.1.0"]);
});

test("a checksums.txt has nothing that isn't understood", () => {
  const sum = "a".repeat(64);
  assert.deepEqual(parseSums(`${sum}  botcore_linux_amd64.tar.gz\n`), { "botcore_linux_amd64.tar.gz": sum });
  assert.throws(() => parseSums(`${sum.slice(1)}  x\n`), /not a line/);
});
