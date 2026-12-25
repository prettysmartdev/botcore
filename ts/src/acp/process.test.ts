import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import type { Readable } from "node:stream";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import type { Logger } from "../core/index.js";
import { AgentProcess } from "./process.js";

const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };
// Ignores the end of its input, and has a child that does so too.
const stubborn = ["sh", "-c", "sleep 300 & echo $! $$; wait"];
const helper = "BOTCORE_ACP_TEST_HELPER";
const unix = { skip: process.platform === "win32" };

/** Reports whether a process runs. One that is dead and that nobody has asked about doesn't. */
function runs(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return process.platform !== "linux" || !readFileSync(`/proc/${pid}/stat`, "utf8").includes(") Z ");
  } catch {
    return false;
  }
}

async function gone(pids: number[]): Promise<void> {
  assert.ok(pids.length > 0 && pids.every((p) => p > 1), `no process ids: ${pids}`);
  for (let i = 0; pids.some(runs); i++) {
    if (i > 6000) assert.fail(`${pids.filter(runs)} still run`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** Reads the process ids that a program prints first. */
const firstLine = async (out: Readable): Promise<number[]> => {
  let text = "";
  for await (const chunk of out.iterator({ destroyOnReturn: false })) {
    text += String(chunk);
    if (text.includes("\n")) break;
  }
  return text.trim().split(" ").map(Number);
};

if (process.env[helper]) {
  // The process that the next test kills.
  const p = await AgentProcess.start(stubborn, process.env, tmpdir(), silent);
  p.stdout.pipe(process.stdout);
} else {
  test("an agent dies with its runner", unix, async () => {
    for (const signal of ["SIGKILL", "SIGTERM"] as const) {
      const runner = spawn(process.execPath, [fileURLToPath(import.meta.url)], {
        env: { ...process.env, [helper]: "1", NODE_TEST_CONTEXT: "" },
        stdio: ["ignore", "pipe", "inherit"],
      });
      const pids = await firstLine(runner.stdout);
      assert.ok(pids.every(runs));
      runner.kill(signal);
      await gone(pids);
    }
  });

  test("closing ends everything the agent started", unix, async () => {
    const p = await AgentProcess.start(stubborn, process.env, tmpdir(), silent);
    const pids = await firstLine(p.stdout);
    const start = performance.now();
    await Promise.all([p.close(), p.close()]);
    assert.ok(p.ended && performance.now() - start < 6_000);
    await gone(pids);
    assert.equal(await p.state(), "signal: terminated");
    p.kill(); // does nothing
    await assert.rejects(p.write("x"));
  });

  test("what is left behind ends with the agent", unix, async () => {
    const p = await AgentProcess.start(["sh", "-c", "sleep 300 & echo $!; exit 4"], process.env, tmpdir(), silent);
    const pids = await firstLine(p.stdout);
    assert.equal(await p.state(), "exit status 4");
    await gone(pids);
  });

  test("stderr is logged line by line", unix, async () => {
    const lines: unknown[] = [];
    const log: Logger = { ...silent, info: (_, fields) => void lines.push(fields?.line) };
    const p = await AgentProcess.start(["sh", "-c", "printf 'one\\n\\n  two\\nthree' >&2"], process.env, tmpdir(), log);
    await p.state();
    for (let i = 0; lines.length < 3 && i < 6000; i++) await new Promise((resolve) => setTimeout(resolve, 10));
    assert.deepEqual(lines, ["one", "two", "three"]);
  });
}
