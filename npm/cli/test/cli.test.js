import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import { appendFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { EventEmitter } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { pack } from "../../../tools/release/pack.mjs";
import { archiveFor, download, Unreachable, unpack } from "../lib/binary.js";

const here = fileURLToPath(new URL("..", import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "botcore-cli-"));
after(() => rmSync(dir, { recursive: true, force: true }));
// These run a script in place of the binary. tools/localrun has the real one, also on Windows.
const skip = process.platform === "win32" && "a script can't stand for an .exe";

/** A copy of the package, and a release whose binary is a script. */
function setUp(name, script) {
  const cli = join(dir, name, "cli");
  for (const part of ["lib", "package.json", "checksums.json"]) cpSync(join(here, part), join(cli, part), { recursive: true });
  const target = archiveFor().replace(/^botcore_|\.tar\.gz$/g, "");
  mkdirSync(join(dir, name, "bin", target), { recursive: true });
  writeFileSync(join(dir, name, "bin", target, process.platform === "win32" ? "botcore.exe" : "botcore"), script);
  const release = join(dir, name, "release");
  pack(join(dir, name, "bin"), release);
  return { cli, release };
}

function run(file, args = [], env = {}) {
  return new Promise((resolve) => {
    execFile(process.execPath, [file, ...args], { env: { ...process.env, ...env } }, (err, stdout, stderr) =>
      resolve({ code: err ? err.code : 0, signal: err?.signal, stdout, stderr }));
  });
}

test("the install fetches the binary, and the launcher runs it", { skip }, async () => {
  const { cli, release } = setUp("install", `#!/bin/sh\necho "args: $*"\nexit 7\n`);
  const env = { BOTCORE_TEST_CLI_RELEASE: pathToFileURL(release).href };
  const installed = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.deepEqual([installed.code, installed.stderr], [0, `@botcore/cli: fetching ${archiveFor()}\n`]);
  // It isn't fetched again.
  rmSync(join(release, archiveFor()));
  const ran = await run(join(cli, "lib/botcore.js"), ["dev", "--port", "1 2"], env);
  assert.deepEqual([ran.code, ran.stdout, ran.stderr], [7, "args: dev --port 1 2\n", ""]);
});

test("without an install script, the first starts fetch it, also at once", { skip }, async () => {
  const { cli, release } = setUp("first", `#!/bin/sh\necho hello\n`);
  const all = await Promise.all([1, 2, 3, 4].map(() => run(join(cli, "lib/botcore.js"), [], { BOTCORE_TEST_CLI_RELEASE: release })));
  for (const { code, stdout } of all) assert.deepEqual([code, stdout], [0, "hello\n"]);
  const [sum] = readdirSync(join(cli, "vendor"));
  assert.deepEqual(readdirSync(join(cli, "vendor", sum)), ["botcore"]);
});

test("nothing with another checksum is stored or run", async () => {
  const { cli, release } = setUp("wrong", `#!/bin/sh\ntouch "${join(dir, "it-ran")}"\n`);
  appendFileSync(join(release, archiveFor()), "x");
  for (const file of ["lib/postinstall.js", "lib/botcore.js"]) {
    const { code, stderr } = await run(join(cli, file), [], { BOTCORE_TEST_CLI_RELEASE: release });
    assert.equal(code, 1);
    assert.match(stderr, /is not what was released/);
  }
  assert.ok(!existsSync(join(cli, "vendor")) && !existsSync(join(dir, "it-ran")));
});

test("a copy without checksums fetches nothing", async () => {
  const { cli } = setUp("none", "");
  const { code, stderr } = await run(join(cli, "lib/botcore.js"), [], { BOTCORE_TEST_CLI_RELEASE: "" });
  assert.equal(code, 1);
  assert.match(stderr, /has no checksum for .*, so it fetches nothing/);
});

test("without a network the install goes on, and the first start says what is wrong", async () => {
  const { cli } = setUp("offline", "");
  writeFileSync(join(cli, "checksums.json"), JSON.stringify({ [archiveFor()]: "0".repeat(64) }));
  // A proxy that isn't there. Older versions of Node don't use one, so nothing resolves either.
  const env = { BOTCORE_TEST_CLI_RELEASE: "", HTTPS_PROXY: "http://127.0.0.1:9", https_proxy: "http://127.0.0.1:9", NO_PROXY: "", no_proxy: "",
    NODE_OPTIONS: `--import=${pathToFileURL(join(dir, "offline.mjs")).href}` };
  writeFileSync(join(dir, "offline.mjs"), `import dns from "node:dns"; dns.lookup = (_, options, done) => done(Object.assign(new Error("no network"), { code: "ENOTFOUND" }));`);
  const installed = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.equal(installed.code, 0, installed.stderr);
  assert.match(installed.stderr, /can't reach github.com.*\n.*the first start of botcore will try again/);
  const started = await run(join(cli, "lib/botcore.js"), [], env);
  assert.equal(started.code, 1);
  assert.match(started.stderr, /^botcore: fetching .*\nbotcore: can't reach github.com/);
});

test("the launcher passes signals on, and how the binary ended", { skip }, async () => {
  const { cli, release } = setUp("signals", `#!/bin/sh\ntrap 'echo stopped; exit 3' TERM\ntrap 'echo interrupted; exit 4' INT\n[ "$1" = die ] && kill -KILL $$\necho up\nwhile :; do sleep 0.05; done\n`);
  const env = { ...process.env, BOTCORE_TEST_CLI_RELEASE: release };
  for (const [signal, says, code] of [["SIGTERM", "stopped", 3], ["SIGINT", "interrupted", 4]]) {
    const child = spawn(process.execPath, [join(cli, "lib/botcore.js")], { env, stdio: ["ignore", "pipe", "ignore"] });
    let out = "";
    child.stdout.on("data", (b) => {
      if (!out) child.kill(signal);
      out += b;
    });
    const ended = await new Promise((resolve) => child.once("close", (...how) => resolve(how)));
    assert.deepEqual([out, ...ended], [`up\n${says}\n`, code, null]);
  }
  assert.equal((await run(join(cli, "lib/botcore.js"), ["die"], env)).signal, "SIGKILL");
});

/** Stands for https.get. answers has [status, location or body] by URL. */
function web(answers, asked = []) {
  return (url, _options, then) => {
    asked.push(url);
    const req = Object.assign(new EventEmitter(), { destroy() {} });
    const [status, what] = answers[url];
    const res = Object.assign(new EventEmitter(), { statusCode: status, headers: status === 302 ? { location: what } : {} });
    setImmediate(() => {
      then(res);
      if (status === 200) res.emit("data", Buffer.from(what));
      res.emit("end");
    });
    return req;
  };
}

test("a download follows redirects, over https only", async () => {
  const get = web({ "https://a/x": [302, "/y"], "https://a/y": [302, "https://b/z?key=1"], "https://b/z?key=1": [200, "data"] });
  assert.equal(String(await download("https://a/x", get)), "data");

  const asked = [];
  await assert.rejects(download("https://a/x", web({ "https://a/x": [302, "http://a/y"] }, asked)), /it is not https/);
  assert.deepEqual(asked, ["https://a/x"]);
  await assert.rejects(download("https://a/x", web({ "https://a/x": [302, "https://a/x"] })), /too many redirects/);
  await assert.rejects(download("https://a/x", web({ "https://a/x": [404] })), (err) => !(err instanceof Unreachable) && /status 404/.test(err.message));
  await assert.rejects(download("https://a/x", web({ "https://a/x": [503] })), Unreachable);
});

test("archives of other systems have names too, and unknown ones say what to do", () => {
  assert.equal(archiveFor("darwin", "arm64"), "botcore_darwin_arm64.tar.gz");
  assert.equal(archiveFor("win32", "x64"), "botcore_windows_amd64.tar.gz");
  assert.throws(() => archiveFor("freebsd", "x64"), /go install/);
  assert.throws(() => archiveFor("linux", "constructor"), /no botcore for/);
});

test("the archives are ordinary ones", { skip }, async () => {
  const { release } = setUp("ordinary", "a".repeat(513));
  assert.equal(String(execFileSync("tar", ["-tzf", join(release, archiveFor())])), "botcore\nLICENSE\n");
  assert.equal(String(execFileSync("tar", ["-xzOf", join(release, archiveFor()), "botcore"])), "a".repeat(513));
  const packed = readFileSync(join(release, archiveFor()));
  assert.equal(String(unpack(packed, "botcore")), "a".repeat(513));
  assert.throws(() => unpack(packed, "other"), /has no other/);
});
