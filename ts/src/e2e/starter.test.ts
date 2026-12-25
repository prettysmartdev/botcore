// The files that `botcore init` writes for TypeScript have no type errors, and work with a
// `botcore dev` in the same directory. The package is the one of this repository, not a
// released one.

import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";
import { promisify } from "node:util";

import { bin, ended, inRepository, required } from "./harness.js";

// Older versions of Node can't run TypeScript.
const [major = 0, minor = 0] = process.versions.node.split(".").map(Number);
const skip =
  (!existsSync(bin) && !required && `${bin} is not there`) || ((major < 22 || (major === 22 && minor < 18)) && "Node is older than 22.18");

const project = mkdtempSync(join(tmpdir(), "botcore starter-"));
const programs: ChildProcess[] = [];
after(async () => {
  for (const p of programs) p.kill("SIGKILL");
  await Promise.all(programs.map(ended));
  rmSync(project, { recursive: true, force: true });
});

const env: NodeJS.ProcessEnv = { ...process.env };
delete env.BOTCORE_URL;
delete env.BOTCORE_TOKEN;
const run = promisify(execFile);

/** Starts a program in the project. */
function start(file: string, args: string[]): ChildProcess {
  const p = spawn(file, args, { cwd: project, env, stdio: ["ignore", "pipe", "inherit"] });
  programs.push(p);
  return p;
}

test("the starter", { skip, timeout: 120_000 }, async () => {
  await run(bin, ["init", "--lang", "ts"], { cwd: project, env });
  mkdirSync(join(project, "node_modules/@botcore"), { recursive: true });
  mkdirSync(join(project, "node_modules/@types"), { recursive: true });
  const link = (name: string, to: string) => symlinkSync(inRepository(to), join(project, "node_modules", name), "junction");
  link("@botcore/sdk", "ts");
  link("@types/node", "ts/node_modules/@types/node");

  const tsc = inRepository("ts/node_modules/typescript/bin/tsc");
  const strict = ["--noEmit", "--strict", "--module", "nodenext", "--target", "es2023", "--types", "node", "--skipLibCheck", "--erasableSyntaxOnly"];
  const check = await run(process.execPath, [tsc, ...strict, "starter/runner.mts", "starter/client.mts"], { cwd: project, env }).catch((e) => e);
  assert.equal(check.stdout, "");

  // What the scripts say, without npm.
  const { scripts } = JSON.parse(readFileSync(join(project, "package.json"), "utf8")) as { scripts: Record<string, string> };
  const script = (name: string) => {
    const [program, ...args] = scripts[name]!.split(" ");
    assert.equal(program, "node");
    return args;
  };
  await assert.rejects(run(process.execPath, script("starter:runner"), { cwd: project, env }), /npx botcore dev/);

  const dev = start(bin, ["dev", "--json"]);
  await new Promise((resolve, reject) => {
    dev.stdout!.once("data", resolve);
    dev.once("exit", () => reject(new Error("botcore dev has ended")));
  });
  const runner = start(process.execPath, script("starter:runner"));
  const client = await run(process.execPath, [...script("starter:client"), "good morning"], { cwd: project, env, timeout: 60_000 });
  assert.equal(client.stdout, 'You said: good morning \n{"status":"done"}\n');
  for (const p of [runner, dev]) {
    p.kill("SIGINT");
    assert.equal(await ended(p), 0, "it stops when it is asked to");
  }
});
