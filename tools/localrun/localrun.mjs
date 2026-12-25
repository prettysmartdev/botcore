// Goes from an empty directory to a first reply, as a developer outside this repository does, on
// Linux, macOS and Windows. The binary and the packages are built from this copy and take the place
// of a release's.
//
//   go       botcore dev and the starter of botcore init, in a Go project
//   npm      the same in a new npm project, with npx and the packed packages, and the test helper
//   upgrade  botcore dev on the database that an earlier version left: testdata/schema-100.db.gz
//            has a thread for the runtime "echo", with one turn that is done and one that waits.
//            A release that has a new schema adds the file of the one before it.
//
// Usage: node localrun.mjs [--binary PATH] [go] [npm] [upgrade]

import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { gunzipSync } from "node:zlib";

import { archiveFor } from "../../npm/cli/lib/binary.js";
import { makePackages, parseSums } from "../release/npm.mjs";
import { pack } from "../release/pack.mjs";

const root = fileURLToPath(new URL("../..", import.meta.url));
const windows = process.platform === "win32";
const exe = windows ? ".exe" : "";
const old = { schema: 100, file: "schema-100.db.gz", thread: "e13b4978-9425-4801-92c1-cd07cb6c9a98" };

const { values, positionals } = parseArgs({ options: { binary: { type: "string" } }, allowPositionals: true });
const parts = positionals.length > 0 ? positionals : ["go", "npm", "upgrade"];
for (const part of parts) assert.ok(["go", "npm", "upgrade"].includes(part), `there is no part ${part}`);

const work = realpathSync.native(mkdtempSync(join(tmpdir(), "botcore-localrun-")));
const programs = new Set();

// What this process has must not decide what a developer's machine would do.
const clean = Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^(BOTCORE_|npm_|GOWORK$|GOFLAGS$)/i.test(name)));

/** Runs a command to its end and returns what it wrote to stdout. */
function run(cwd, command, args, env = {}) {
  console.log(`$ ${command} ${args.join(" ")}`);
  const [file, all, how] = shelled(command, args);
  const done = spawnSync(file, all, { ...how, cwd, env: { ...clean, ...env }, encoding: "utf8", timeout: 300_000 });
  if (done.status !== 0) throw new Error(`${command} ended with ${done.error ?? done.signal ?? done.status}\n${done.stdout}${done.stderr}`);
  return done.stdout;
}

/** What to give spawn. On Windows, npm and npx are scripts that only a shell starts. */
function shelled(command, args) {
  if (!windows || !["npm", "npx"].includes(command)) return [command, args, {}];
  return [[command, ...args.map((a) => (/\s/.test(a) ? `"${a}"` : a))].join(" "), [], { shell: true }];
}

/** A program that goes on. A process group of its own has everything that it starts. */
class Program {
  output = "";
  ended;

  constructor(cwd, command, args, env = {}) {
    console.log(`$ ${command} ${args.join(" ")} &`);
    this.command = command;
    const [file, all, how] = shelled(command, args);
    this.process = spawn(file, all, { ...how, cwd, env: { ...clean, ...env }, detached: !windows, stdio: ["ignore", "pipe", "pipe"] });
    for (const out of [this.process.stdout, this.process.stderr]) out.on("data", (b) => (this.output += b));
    this.closed = new Promise((resolve) => {
      this.process.once("error", (err) => resolve((this.ended = String(err))));
      this.process.once("close", (code, signal) => resolve((this.ended = signal ?? code)));
    });
    programs.add(this);
  }

  /** Stops it as Ctrl-C does, which Windows can't do for another process. */
  async stop() {
    programs.delete(this);
    if (this.ended !== undefined) throw new Error(`${this.command} ended by itself with ${this.ended}\n${this.output}`);
    if (windows) spawnSync("taskkill", ["/T", "/F", "/PID", String(this.process.pid)]);
    else process.kill(-this.process.pid, "SIGINT");
    const late = setTimeout(() => this.kill(), 20_000);
    const how = await this.closed;
    clearTimeout(late);
    return how;
  }

  kill() {
    if (windows) spawnSync("taskkill", ["/T", "/F", "/PID", String(this.process.pid)]);
    else {
      try {
        process.kill(-this.process.pid, "SIGKILL");
      } catch {
        // It is gone.
      }
    }
  }
}

/** Waits until get returns something. Only if it is over may the program have ended. */
async function until(what, program, get, over = false) {
  for (const deadline = performance.now() + 60_000; ; ) {
    const got = await get();
    if (got !== undefined) return got;
    if (!over && program.ended !== undefined) throw new Error(`${program.command} ended with ${program.ended} instead of ${what}\n${program.output}`);
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}\n${program.output}`);
    await sleep(50);
  }
}

/** Starts `botcore dev` in a project, and returns it with what its dev.env says. */
async function dev(project, command, args = [], env = {}) {
  const program = new Program(project, command, args, env);
  const values = await until("serving", program, async () => {
    const file = join(project, ".botcore", "dev.env");
    if (!existsSync(file)) return undefined;
    const lines = readFileSync(file, "utf8").split(/\r?\n/).filter((line) => line.includes("="));
    const found = Object.fromEntries(lines.map((line) => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)]));
    return found.BOTCORE_URL && (await fetch(found.BOTCORE_URL).then(() => found, () => undefined));
  });
  console.log(`botcore dev serves at ${values.BOTCORE_URL}`);
  return { program, values };
}

/** Stops a program that should end well when it is told to. */
async function stopped(program) {
  const how = await program.stop();
  if (!windows) assert.equal(how, 0, `${program.command} ended with ${how}\n${program.output}`);
}

function build() {
  const target = archiveFor().replace(/^botcore_|\.tar\.gz$/g, "");
  const dir = join(work, "bin", target);
  const binary = join(dir, `botcore${exe}`);
  mkdirSync(dir, { recursive: true });
  if (values.binary) copyFileSync(values.binary, binary);
  else execFileSync("go", ["build", "-o", binary, "./cmd/botcore"], { cwd: join(root, "server"), stdio: "inherit" });
  console.log(run(work, binary, ["version"]).trim());
  return binary;
}

/** A Go project with the starter, on the modules of this copy. Returns the starter's program. */
let starter;
function goStarter(binary) {
  if (starter) return starter;
  const project = join(work, "go-app");
  mkdirSync(project);
  run(project, binary, ["init", "--lang", "go"]);
  const module = "github.com/prettysmartdev/botcore";
  const here = ["proto", "sdk"].flatMap((name) => ["-replace", `${module}/${name}=${join(root, name)}`]);
  run(project, "go", ["mod", "edit", ...here], { GOWORK: "off" });
  run(project, "go", ["mod", "tidy"], { GOWORK: "off" });
  // Not `go run`, whose program outlives it.
  const program = join(work, `starter${exe}`);
  run(project, "go", ["build", "-o", program, "./starter"], { GOWORK: "off" });
  return (starter = { project, program });
}

async function inGo(binary) {
  const { project, program } = goStarter(binary);
  const { program: botcore } = await dev(project, binary, ["dev"]);
  const runner = new Program(project, program, ["runner"]);
  assert.match(run(project, program, ["client", "Hello there"]), /You said: Hello there/);
  await stopped(runner);
  await stopped(botcore);
}

async function inNPM() {
  const release = join(work, "release");
  pack(join(work, "bin"), release);
  run(join(root, "ts"), "npm", ["run", "build"]);
  const packages = join(work, "packages");
  makePackages("0.0.0-localrun", parseSums(readFileSync(join(release, "checksums.txt"), "utf8")), packages);
  const [cli, sdk] = ["cli", "sdk"].map((name) => join(packages, readdirSync(packages).find((file) => file.startsWith(`botcore-${name}-`))));
  const env = { BOTCORE_TEST_CLI_RELEASE: release };

  // Without install scripts, the first npx fetches the binary.
  const bare = join(work, "bare-app");
  mkdirSync(bare);
  run(bare, "npm", ["init", "-y"]);
  run(bare, "npm", ["install", "--ignore-scripts", "--save-dev", cli], env);
  run(bare, "npx", ["botcore", "version"], env);

  const project = join(work, "npm-app");
  mkdirSync(project);
  run(project, "npm", ["init", "-y"]);
  run(project, "npm", ["install", sdk]);
  run(project, "npm", ["install", "--save-dev", cli], env);
  // From here on there is no release to fetch from: the install has done it.
  run(project, "npx", ["botcore", "init", "--lang", "ts"]);
  const { program: botcore } = await dev(project, "npx", ["botcore", "dev"]);
  const runner = new Program(project, "npm", ["run", "starter:runner"]);
  assert.match(run(project, "npm", ["run", "starter:client", "--", "Hello there"]), /You said: Hello there/);
  await runner.stop(); // npm's exit code after a signal is its own
  await botcore.stop();

  writeFileSync(join(project, "helper.mjs"), `
import { startBotcore } from "@botcore/sdk/testing";
import { Client } from "@botcore/sdk/client";
const botcore = await startBotcore();
const client = new Client({ url: botcore.url, token: botcore.token });
console.log("thread", await client.create({ scope: ["demo"], runtime: "echo" }));
client.close();
await botcore.stop();
`);
  assert.match(run(project, process.execPath, ["helper.mjs"]), /^thread /);

  // Nothing stays behind if the tests' own process is killed.
  writeFileSync(join(project, "killed.mjs"), `
import { startBotcore } from "@botcore/sdk/testing";
console.log((await startBotcore()).url + ";");
setInterval(() => {}, 1000);
`);
  const killed = new Program(project, process.execPath, ["killed.mjs"], { TMPDIR: work, TEMP: work, TMP: work });
  const url = await until("the helper", killed, () => /^(http\S+);/m.exec(killed.output)?.[1]);
  await fetch(url);
  killed.process.kill("SIGKILL");
  await killed.closed;
  programs.delete(killed);
  await until("botcore to stop", killed, () => fetch(url).then(() => undefined, () => true), true);
}

async function upgrade(binary) {
  const { program } = goStarter(binary);
  const project = join(work, "old-app");
  mkdirSync(join(project, ".botcore"), { recursive: true });
  writeFileSync(join(project, ".botcore", "dev.lock"), ""); // by which botcore dev knows its own directory
  writeFileSync(join(project, ".botcore", "dev.db"), gunzipSync(readFileSync(new URL(`testdata/${old.file}`, import.meta.url))));
  const schema = JSON.parse(run(project, binary, ["version", "--json"])).schema_version;
  assert.ok(schema > old.schema, `testdata/${old.file} is not older than this botcore, whose schema is ${schema}`);
  const check = () => {
    const { stdout } = spawnSync(binary, ["doctor", "--json"], { cwd: project, env: clean, encoding: "utf8", timeout: 60_000 });
    return JSON.parse(stdout).checks.find((c) => c.name === "schema");
  };
  const refused = check();
  assert.equal(refused.status, "failed", refused.message);
  assert.match(refused.message, new RegExp(`\\b${old.schema}\\b.*\\b${schema}\\b`));
  const { program: botcore, values: env } = await dev(project, binary, ["dev"]);
  assert.deepEqual([check().status, check().message.includes(` ${schema},`)], ["ok", true]);
  const call = async (method, body) => {
    const answer = await fetch(`${env.BOTCORE_URL}/botcore.v1.ClientService/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Botcore-Protocol-Version": "2", Authorization: `Bearer ${env.BOTCORE_TOKEN}` },
      body: JSON.stringify(body),
    });
    const got = await answer.json();
    assert.equal(answer.status, 200, JSON.stringify(got));
    return got;
  };
  // The lists need what version 101 adds.
  assert.deepEqual((await call("ListThreads", {})).threads.map((t) => t.id), [old.thread]);
  await call("ListRunners", {});
  const said = async () => {
    const body = await call("ListEvents", { threadId: old.thread });
    const texts = body.events.filter((e) => e.type === "step.text").map((e) => JSON.parse(Buffer.from(e.data, "base64")).text);
    return { text: texts.join(""), ends: body.events.filter((e) => e.type === "turn.ended").length };
  };
  const before = await said();
  assert.deepEqual([before.text, before.ends], ["You said: before the upgrade", 1]);
  const runner = new Program(project, program, ["runner"]);
  const after = await until("the turn that waited", runner, async () => {
    const now = await said();
    return now.ends === 2 ? now : undefined;
  });
  assert.match(after.text, /before the upgrade.*You said: after the upgrade/);
  await stopped(runner);
  await stopped(botcore);
}

let failed;
try {
  const binary = build();
  if (parts.includes("go")) await inGo(binary);
  if (parts.includes("npm")) await inNPM();
  if (parts.includes("upgrade")) await upgrade(binary);
  console.log(`localrun: ${parts.join(", ")} work`);
} catch (err) {
  console.error(err);
  failed = true;
} finally {
  for (const program of programs) {
    if (failed) console.error(`--- ${program.command}\n${program.output}`);
    program.kill();
    await program.closed;
  }
  rmSync(work, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
}
process.exitCode = failed ? 1 : 0;
