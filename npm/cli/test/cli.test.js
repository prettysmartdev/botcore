import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { EventEmitter } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { parseSums } from "../../../tools/release/npm.mjs";
import { pack } from "../../../tools/release/pack.mjs";
import { archiveFor, archives, download, fetchRetrying, Unreachable, unpack } from "../lib/binary.js";

const here = fileURLToPath(new URL("..", import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "botcore-cli-"));
after(() => rmSync(dir, { recursive: true, force: true }));
// These run a script in place of the binary. tools/localrun has the real one.

/** A copy of the package as a release makes it, and that release, whose binary is a script. */
function setUp(name, script) {
  const cli = join(dir, name, "cli");
  for (const part of ["lib", "package.json"]) cpSync(join(here, part), join(cli, part), { recursive: true });
  const target = archiveFor().replace(/^botcore_|\.tar\.gz$/g, "");
  mkdirSync(join(dir, name, "bin", target), { recursive: true });
  writeFileSync(join(dir, name, "bin", target, "botcore"), script);
  const release = join(dir, name, "release");
  pack(join(dir, name, "bin"), release);
  writeFileSync(join(cli, "checksums.json"), JSON.stringify(parseSums(readFileSync(join(release, "checksums.txt"), "utf8"))));
  return { cli, release };
}

function run(file, args = [], env = {}) {
  return new Promise((resolve) => {
    execFile(process.execPath, [file, ...args], { env: { ...process.env, ...env } }, (err, stdout, stderr) =>
      resolve({ code: err ? err.code : 0, signal: err?.signal, stdout, stderr }));
  });
}

test("the install fetches the binary, and the launcher runs it", async () => {
  const { cli, release } = setUp("install", `#!/bin/sh\necho "args: $*"\nexit 7\n`);
  const env = { BOTCORE_TEST_CLI_RELEASE: pathToFileURL(release).href };
  const installed = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.equal(installed.code, 0, installed.stderr);
  assert.match(installed.stderr, /^@botcore\/cli: BOTCORE_TEST_CLI_RELEASE is set, so botcore_\S+ comes from file:\S+ and not from the release\n$/);
  // It isn't fetched again.
  rmSync(join(release, archiveFor()));
  const ran = await run(join(cli, "lib/botcore.js"), ["dev", "--port", "1 2"], env);
  assert.deepEqual([ran.code, ran.stdout, ran.stderr], [7, "args: dev --port 1 2\n", ""]);
});

test("without an install script, the first starts fetch it, also at once", async () => {
  const { cli, release } = setUp("first", `#!/bin/sh\necho hello\n`);
  const all = await Promise.all([1, 2, 3, 4].map(() => run(join(cli, "lib/botcore.js"), [], { BOTCORE_TEST_CLI_RELEASE: release })));
  for (const { code, stdout } of all) assert.deepEqual([code, stdout], [0, "hello\n"]);
  const [sum] = readdirSync(join(cli, "vendor"));
  assert.deepEqual(readdirSync(join(cli, "vendor", sum)), ["botcore"]);
});

test("path.js prints where the binary is, and has it fetched first", async () => {
  const { cli, release } = setUp("path", `#!/bin/sh\necho hello\n`);
  for (const env of [{ BOTCORE_TEST_CLI_RELEASE: release }, { BOTCORE_TEST_CLI_RELEASE: "" }]) {
    const { code, stdout } = await run(join(cli, "lib/path.js"), [], env);
    assert.equal(code, 0);
    assert.equal(String(execFileSync(stdout.trimEnd())), "hello\n");
  }
});

test("nothing with another checksum is stored or run, whatever the release says of it", async () => {
  const { cli } = setUp("wrong", `#!/bin/sh\necho right\n`);
  // Complete, with a checksums.txt that fits.
  const { release } = setUp("other", `#!/bin/sh\ntouch "${join(dir, "it-ran")}"\n`);
  for (const file of ["lib/postinstall.js", "lib/botcore.js", "lib/path.js"]) {
    const { code, stderr } = await run(join(cli, file), [], { BOTCORE_TEST_CLI_RELEASE: release });
    assert.equal(code, 1);
    assert.match(stderr, /is not what was released/);
  }
  assert.ok(!existsSync(join(cli, "vendor")) && !existsSync(join(dir, "it-ran")));
});

test("a copy without checksums fetches nothing", async () => {
  const { cli } = setUp("none", "");
  writeFileSync(join(cli, "checksums.json"), "{}");
  const { code, stderr } = await run(join(cli, "lib/botcore.js"), [], { BOTCORE_TEST_CLI_RELEASE: "" });
  assert.equal(code, 1);
  assert.match(stderr, /has no checksum for .*, so it fetches nothing/);
  assert.equal((await run(join(cli, "lib/postinstall.js"))).code, 0);
});

test("only a wrong checksum fails an install", async () => {
  const { cli, release } = setUp("install-fails", "");
  rmSync(join(release, archiveFor()));
  const missing = await run(join(cli, "lib/postinstall.js"), [], { BOTCORE_TEST_CLI_RELEASE: release });
  assert.equal(missing.code, 0);
  assert.match(missing.stderr, /ENOENT[^]*its first start tries again/);
  writeFileSync(join(dir, "odd.mjs"), `Object.defineProperty(process, "platform", { value: "freebsd" });`);
  const env = { NODE_OPTIONS: `--import=${pathToFileURL(join(dir, "odd.mjs")).href}` };
  const odd = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.equal(odd.code, 0);
  assert.match(odd.stderr, /there is no botcore for freebsd/);
  assert.equal((await run(join(cli, "lib/botcore.js"), [], env)).code, 1);
});

test("on Windows it says that there is no botcore for it, and nothing more", async () => {
  const { cli } = setUp("windows", "");
  writeFileSync(join(dir, "windows.mjs"), `Object.defineProperty(process, "platform", { value: "win32" });`);
  const env = { NODE_OPTIONS: `--import=${pathToFileURL(join(dir, "windows.mjs")).href}` };
  const said = "there is no botcore for Windows. There is one for Linux and macOS on x64 and arm64.\n";
  for (const file of ["lib/botcore.js", "lib/path.js"]) {
    const started = await run(join(cli, file), ["dev"], env);
    assert.deepEqual([started.code, started.stdout, started.stderr], [1, "", `botcore: ${said}`]);
  }
  const installed = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.equal(installed.code, 0);
  assert.equal(installed.stderr, `@botcore/cli: ${said}@botcore/cli: botcore isn't there yet; its first start tries again\n`);
});

test("without a network the install goes on, and the first start says what is wrong", async () => {
  const { cli } = setUp("offline", "");
  // A proxy that isn't there. Older versions of Node don't use one, so nothing resolves either.
  const env = { BOTCORE_TEST_CLI_RELEASE: "", HTTPS_PROXY: "http://127.0.0.1:9", https_proxy: "http://127.0.0.1:9", NO_PROXY: "", no_proxy: "",
    NODE_OPTIONS: `--import=${pathToFileURL(join(dir, "offline.mjs")).href}` };
  writeFileSync(join(dir, "offline.mjs"), `import dns from "node:dns"; dns.lookup = (_, options, done) => done(Object.assign(new Error("no network"), { code: "ENOTFOUND" }));`);
  const installed = await run(join(cli, "lib/postinstall.js"), [], env);
  assert.equal(installed.code, 0, installed.stderr);
  assert.match(installed.stderr, /can't reach github.com.*\n.*its first start tries again/);
  const started = await run(join(cli, "lib/botcore.js"), [], env);
  assert.equal(started.code, 1);
  assert.match(started.stderr, /^botcore: fetching .*\nbotcore: can't reach github.com/);
});

test("the launcher passes signals on, and how the binary ended", async () => {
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

test("a signal for the launcher alone gets to the binary in a terminal too", { skip: process.platform !== "linux" && "only Linux has this script(1)" }, async () => {
  const { cli, release } = setUp("terminal", `#!/bin/sh\ntrap 'echo interrupted; exit 4' INT\necho "launcher $PPID"\nwhile :; do sleep 0.05; done\n`);
  const terminal = spawn("script", ["-qec", `"${process.execPath}" "${join(cli, "lib/botcore.js")}"`, "/dev/null"],
    { env: { ...process.env, BOTCORE_TEST_CLI_RELEASE: release }, stdio: ["pipe", "pipe", "ignore"] });
  let out = "";
  terminal.stdout.on("data", (b) => {
    const pid = /launcher (\d+)/.exec((out += b))?.[1];
    if (pid && !out.includes("interrupted")) process.kill(Number(pid), "SIGINT");
  });
  const code = await new Promise((resolve) => terminal.once("close", resolve));
  assert.match(out, /interrupted/);
  assert.equal(code, 4);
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
  assert.equal(String(await download("https://a/x", { get })), "data");

  const asked = [];
  await assert.rejects(download("https://a/x", { get: web({ "https://a/x": [302, "http://a/y"] }, asked) }), /it is not https/);
  assert.deepEqual(asked, ["https://a/x"]);
  await assert.rejects(download("https://a/x", { get: web({ "https://a/x": [302, "https://a/x"] }) }), /too many redirects/);
  await assert.rejects(download("https://a/x", { get: web({ "https://a/x": [404] }) }), (err) => !(err instanceof Unreachable) && /status 404/.test(err.message));
  await assert.rejects(download("https://a/x", { get: web({ "https://a/x": [503] }) }), Unreachable);
});

/** Stands for https.get, with an answer that send writes as it likes. */
function slow(send, asked = []) {
  return (url, _options, then) => {
    asked.push(url);
    const res = Object.assign(new EventEmitter(), { statusCode: 200, headers: {} });
    const req = Object.assign(new EventEmitter(), { destroy: () => (req.destroyed = true) });
    setImmediate(() => {
      then(res);
      send(res, req);
    });
    return req;
  };
}

test("a fetch has an end, also if a little comes all the time", async () => {
  let gone;
  const get = slow((res, req) => {
    const drip = setInterval(() => {
      if (req.destroyed) clearInterval(drip), (gone = true);
      else res.emit("data", Buffer.from("x"));
    }, 5);
  });
  const began = performance.now();
  await assert.rejects(fetchRetrying("https://a/x", { get, limit: 200, pause: 1 }), /can't reach a: it took too long/);
  assert.ok(performance.now() - began < 5000);
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.ok(gone, "the request goes on");
});

test("only what can pass is tried again", async () => {
  const tried = async (get, error) => {
    const asked = [];
    await assert.rejects(fetchRetrying("https://a/x", { get: get(asked), pause: 1 }), error);
    return asked.length;
  };
  assert.equal(await tried((asked) => web({ "https://a/x": [503] }, asked), /503/), 3);
  assert.equal(await tried((asked) => web({ "https://a/x": [403] }, asked), /403/), 1);
  assert.equal(await tried((asked) => web({ "https://a/x": [404] }, asked), /404/), 1);
  const huge = { length: 400 << 20 };
  assert.equal(await tried((asked) => slow((res) => res.emit("data", huge), asked), /far too large/), 1);
});

test("archives of other systems have names too, and unknown ones say what to do", () => {
  assert.equal(archiveFor("darwin", "arm64"), "botcore_darwin_arm64.tar.gz");
  assert.equal(new Set(archives).size, 4);
  assert.throws(() => archiveFor("win32", "x64"), (err) => /no botcore for Windows/.test(err.message) && !/go install/.test(err.message));
  assert.throws(() => archiveFor("freebsd", "x64"), /go install/);
  assert.throws(() => archiveFor("linux", "constructor"), /no botcore for/);
});

test("the archives are ordinary ones", async () => {
  const { release } = setUp("ordinary", "a".repeat(513));
  assert.equal(String(execFileSync("tar", ["-tzf", join(release, archiveFor())])), "botcore\nLICENSE\n");
  assert.equal(String(execFileSync("tar", ["-xzOf", join(release, archiveFor()), "botcore"])), "a".repeat(513));
  const packed = readFileSync(join(release, archiveFor()));
  assert.equal(String(unpack(packed, "botcore")), "a".repeat(513));
  assert.throws(() => unpack(packed, "other"), /has no other/);
});
