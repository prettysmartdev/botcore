// With a stand-in for the binary. The real one is in ../e2e/testing.test.ts.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";

import { startBotcore } from "./index.js";

const dir = mkdtempSync(join(tmpdir(), "botcore-testing-"));
after(() => rmSync(dir, { recursive: true }));

/** Writes a program that `botcore dev` could be. `args` has its options, and it runs `then`. */
function fake(name: string, then: string): string {
  const file = join(dir, `${name}.cjs`);
  writeFileSync(file, `
const fs = require("node:fs"), http = require("node:http"), path = require("node:path");
const args = process.argv.slice(2);
const option = (name) => args[args.indexOf(name) + 1];
const url = "http://127.0.0.1:" + option("--port");
const home = option("--dir");
function serve(then) {
  http.createServer((req, res) => {
    if (req.url === "/die") res.once("close", () => { console.error("out of luck"); process.exit(7); });
    res.end(JSON.stringify(args));
  }).listen(option("--port"), "127.0.0.1", then)
    .on("error", () => { console.error("the port is taken"); process.exit(1); });
}
const env = () => fs.writeFileSync(path.join(home, "dev.env"), "# for a runner\\r\\nBOTCORE_URL=" + url + "\\r\\nBOTCORE_TOKEN=a-token\\r\\n");
${then}`);
  return file;
}

const normal = `process.stdin.on("end", () => process.exit()).resume();
env(); serve(() => console.error(JSON.stringify({ msg: "botcore is serving" })));`;
/** What a program runs before it starts a botcore, to have the process as `child`. */
const catchChild = `let child;
(await import("node:diagnostics_channel")).subscribe("child_process", (m) => (child = m.process));`;
/** Has it die, and waits until this process knows that. */
const die = `await fetch(botcore.url + "/die").catch(() => {});
child.ref();
if (child.exitCode === null) await new Promise((resolve) => child.once("exit", resolve));`;

const ask = async (url: string) => (await (await fetch(url)).json()) as string[];

test("it starts and stops one, and removes its directory", async () => {
  let log = "";
  const botcore = await startBotcore({ binary: fake("normal", normal), log: (text) => (log += text) });
  const args = await ask(botcore.url);
  assert.equal(botcore.token, "a-token");
  assert.deepEqual(args.slice(0, 5), ["dev", "--no-tui", "--json", "--stop-with-stdin", "--dir"]);
  assert.match(log, /botcore is serving/);
  const home = args[5]!;
  assert.ok(existsSync(home));
  await Promise.all([botcore.stop(), botcore.stop()]);
  assert.ok(!existsSync(home));
  await assert.rejects(fetch(botcore.url));
});

test("several at once are apart", async () => {
  const binary = fake("several", normal);
  const all = await Promise.all([1, 2, 3].map(() => startBotcore({ binary })));
  assert.equal(new Set(all.map((b) => b.url)).size, 3);
  await Promise.all(all.map((b) => b.stop()));
});

test("it doesn't get the settings of another botcore", async () => {
  process.env.BOTCORE_DATABASE_URL = "postgres://production/botcore";
  try {
    const binary = fake("settings", `if (process.env.BOTCORE_DATABASE_URL) process.exit(3);\n${normal}`);
    await (await startBotcore({ binary })).stop();
  } finally {
    delete process.env.BOTCORE_DATABASE_URL;
  }
});

test("it passes the settings of the option env on, and no others", async () => {
  process.env.BOTCORE_LEASE_TTL = "9s";
  process.env.BOTCORE_LOG_LEVEL = "debug";
  try {
    const binary = fake("env", `console.log("got", process.env.BOTCORE_LEASE_TTL, process.env.BOTCORE_LOG_LEVEL, !!process.env.PATH);\n${normal}`);
    let log = "";
    await (await startBotcore({ binary, env: { BOTCORE_LEASE_TTL: "4s" }, log: (text) => (log += text) })).stop();
    assert.match(log, /got 4s undefined true/);
  } finally {
    delete process.env.BOTCORE_LEASE_TTL;
    delete process.env.BOTCORE_LOG_LEVEL;
  }
});

test("it refuses settings that are its own, or not botcore's", async () => {
  const mark = join(dir, "refused");
  const binary = fake("refused", `fs.writeFileSync(${JSON.stringify(mark)}, ""); process.exit(1);`);
  for (const name of ["BOTCORE_DATABASE_URL", "BOTCORE_LISTEN", "BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY", "BOTCORE_TOKEN", "BOTCORE_INSTALLATION_KEY", "BOTCORE_INSTALLATION_KEY_FILE"]) {
    await assert.rejects(startBotcore({ binary, env: { [name]: "a-secret" } }), (err: Error) => err.message.includes(`can't set ${name}`) && !err.message.includes("a-secret"));
  }
  await assert.rejects(startBotcore({ binary, env: { PATH: "/tmp" } }), /env has PATH, but takes only settings of botcore/);
  await assert.rejects(startBotcore({ binary, env: { lease_ttl: "4s" } }), /start with BOTCORE_/);
  assert.ok(!existsSync(mark), "it started one");
});

test("it says why there is none", async () => {
  await assert.rejects(startBotcore({ binary: fake("broken", `console.error("the schema is odd"); process.exit(1);`) }), /exit code 1\nthe schema is odd/);
  await assert.rejects(startBotcore({ binary: join(dir, "nothing") }), /there is no .*nothing/);
  await assert.rejects(startBotcore({ binary: "no-such-botcore" }), /ENOENT/);
  const slow = fake("slow", `console.log("still at it"); setInterval(() => {}, 1000);`);
  await assert.rejects(startBotcore({ binary: slow, timeout: 5000 }), /not start in time\nstill at it/);
});

test("it takes another port if somebody was faster", async () => {
  const mark = join(dir, "tried");
  const binary = fake("race", `
if (!fs.existsSync(${JSON.stringify(mark)})) {
  // Another process has the port, and this one ends because of it.
  fs.writeFileSync(${JSON.stringify(mark)}, option("--port"));
  const other = require("node:child_process").spawn(process.execPath, ["-e",
    "require('node:net').createServer().listen(" + option("--port") + ", '127.0.0.1', () => { console.log('up'); setTimeout(() => process.exit(), 3000); })"],
    { detached: true, stdio: ["ignore", "pipe", "ignore"] }); // not a part of this one
  other.stdout.once("data", () => process.exit(1));
} else { ${normal} }`);
  const botcore = await startBotcore({ binary });
  assert.ok(!botcore.url.endsWith(`:${readFileSync(mark, "utf8")}`));
  await botcore.stop();
});

test("nothing is left if it can't be started at all", async () => {
  const temporary = join(dir, "temporary");
  mkdirSync(temporary);
  const before = process.env.TMPDIR;
  process.env.TMPDIR = temporary;
  try {
    await assert.rejects(startBotcore({ binary: "bot\0core" }), /null bytes/);
    assert.deepEqual(readdirSync(temporary), []);
  } finally {
    if (before === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = before;
  }
});

const alive = (pid: number) => {
  try {
    return process.kill(pid, 0);
  } catch {
    return false;
  }
};

/** Waits until no process has the id. */
async function gone(pid: number): Promise<void> {
  for (const deadline = performance.now() + 20_000; alive(pid); await sleep(20)) {
    assert.ok(performance.now() < deadline, `process ${pid} is left`);
  }
}

// A botcore that started another process, which holds its output.
const parent = `
const child = require("node:child_process").spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: ["ignore", "inherit", "inherit"] });
console.error("child " + child.pid + ".");`;

test("stop has an end if something else holds the output, and leaves nothing", { skip: process.platform === "win32" && "it has no process groups" }, async () => {
  let log = "";
  const botcore = await startBotcore({ binary: fake("parent", `${parent}\n${normal}`), log: (text) => (log += text) });
  await botcore.stop();
  await gone(Number(/child (\d+)\./.exec(log)![1]));
});

test("stop kills a botcore that doesn't stop", async () => {
  let log = "";
  const deaf = fake("deaf", `${parent}\n${normal.replace("process.exit()", "{}")}\nconsole.error("self " + process.pid + ".");`);
  const botcore = await startBotcore({ binary: deaf, log: (text) => (log += text) });
  await botcore.stop();
  for (const name of ["child", "self"]) await gone(Number(new RegExp(`${name} (\\d+)\\.`).exec(log)![1]));
});

test("the end of the test process signals only a botcore that still runs", { skip: process.platform === "win32" && "it has no process groups" }, async () => {
  const module = JSON.stringify(new URL("./index.js", import.meta.url).href);
  const signalled = async (binary: string, wait: string) => {
    const program = `
      const { startBotcore } = await import(${module});
      ${catchChild}
      const botcore = await startBotcore({ binary: ${JSON.stringify(binary)} });
      ${wait}
      const signals = [], kill = process.kill;
      process.kill = (...args) => { signals.push(args); return kill(...args); };
      process.once("exit", () => console.log(JSON.stringify(signals)));
      process.exit();`;
    const { stdout } = await promisify(execFile)(process.execPath, ["--input-type=module", "-e", program], { timeout: 60_000 });
    return JSON.parse(stdout) as [number, string][];
  };
  const [one, ...others] = await signalled(fake("lives", normal), "");
  assert.ok(one![0] < 0 && one![1] === "SIGKILL" && others.length === 0);
  // stop would say so too, but this is a test that forgot it.
  assert.deepEqual(await signalled(fake("dies-early", normal), die), []);
});

test("stop says if it had ended by itself", async () => {
  const started: ChildProcess[] = [];
  const catches = (m: unknown) => started.push((m as { process: ChildProcess }).process);
  subscribe("child_process", catches);
  const botcore = await startBotcore({ binary: fake("dies", normal) }).finally(() => unsubscribe("child_process", catches));
  const child = started.at(-1)!;
  await fetch(`${botcore.url}/die`).catch(() => {});
  child.ref();
  if (child.exitCode === null) await new Promise((resolve) => child.once("exit", resolve));
  await assert.rejects(botcore.stop(), /ended by itself, with the exit code 7\n[^]*out of luck/);
});

test("it finds the one of the project, and a test that forgets to stop it ends", { skip: process.platform === "win32" && "a script is no program there" }, async () => {
  const cli = join(dir, "app", "node_modules", "@botcore", "cli");
  mkdirSync(cli, { recursive: true });
  writeFileSync(join(cli, "package.json"), JSON.stringify({ name: "@botcore/cli", version: "1.0.0", type: "module" }));
  mkdirSync(join(cli, "lib"));
  // path.js prints a path, and the test starts that file by itself.
  const binary = join(dir, "botcore");
  writeFileSync(binary, `#!${process.execPath}\n${readFileSync(fake("project", normal), "utf8")}`, { mode: 0o755 });
  writeFileSync(join(cli, "lib", "path.js"), `console.log(${JSON.stringify(binary)});`);
  const module = JSON.stringify(new URL("./index.js", import.meta.url).href);
  const program = `
    const { startBotcore } = await import(${module});
    const botcore = await startBotcore();
    console.log(JSON.stringify([botcore.url, await (await fetch(botcore.url)).json()]));`;
  const { stdout } = await promisify(execFile)(process.execPath, ["--input-type=module", "-e", program], { cwd: join(dir, "app"), timeout: 60_000 });
  const [url, args] = JSON.parse(stdout) as [string, string[]];
  assert.ok(!existsSync(args[5]!), "its directory is left");
  await assert.rejects(fetch(url));
});
