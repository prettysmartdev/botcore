// What the harness and the runners do when the test that started them ends early.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import * as net from "node:net";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { ended, listen, World } from "./harness.js";

const helper = "BOTCORE_E2E_TEST_HELPER";
const port = process.env[helper];

if (port) {
  // The test that is interrupted. Like botcore, its programs don't look at their stdin. They have a
  // connection to the test below, and end with it.
  const program = `require("node:net").connect(${Number(port)}, "127.0.0.1").on("error", () => {}).on("close", () => process.exit()).resume()`;
  for (const world of [new World("sqlite"), new World("sqlite")]) world.program(process.execPath, ["-e", program], {});
} else {
  test("a test that is interrupted takes its programs with it", async (t) => {
    for (const signal of ["SIGINT", "SIGTERM"] as const) {
      await t.test(signal, { timeout: 60_000 }, async (t) => {
        let open = 0;
        let gone = 0;
        const { promise: both, resolve: started } = Promise.withResolvers<void>();
        const { promise: none, resolve: over } = Promise.withResolvers<void>();
        const sockets: net.Socket[] = [];
        const server = net.createServer((socket) => {
          sockets.push(socket);
          socket.on("error", () => {}).resume().once("close", () => ++gone === 2 && over());
          if (++open === 2) started();
        });
        const url = new URL(await listen(server));
        const interrupted = spawn(process.execPath, [fileURLToPath(import.meta.url)], {
          env: { ...process.env, [helper]: url.port, NODE_TEST_CONTEXT: "" },
          stdio: ["ignore", "ignore", "inherit"],
        });
        t.after(() => {
          interrupted.kill("SIGKILL");
          for (const s of sockets) s.destroy(); // which ends a program that was left behind
          server.close();
        });
        await both;
        interrupted.kill(signal);
        await ended(interrupted);
        assert.equal(interrupted.signalCode, signal);
        await none;
      });
    }
  });

  // Somebody who starts a runner by hand can give it that.
  test("a runner whose stdin is /dev/null says why it ends", async (t) => {
    const config = {
      botcore_url: "http://127.0.0.1:1", suite_url: "http://127.0.0.1:1", token: "", runner_id: "r", max_turns: 1, idle_ms: -1,
      runtimes: [{ kind: "script", name: "a", capabilities: {} }],
    };
    for (const [file, env, want] of [
      ["../conformance/main.js", { CONFORMANCE_CONFIG: JSON.stringify(config) }, /the suite is gone/],
      ["runner.js", { EXAMPLE_END_WITH_STDIN: "1", BOTCORE_URL: "http://127.0.0.1:1", BOTCORE_TOKEN: "t", RUNTIME: "a", TEST_URL: "http://127.0.0.1:1" }, /the test that started this process is gone/],
    ] as const) {
      await t.test(file, { timeout: 60_000 }, async (t) => {
        const p = spawn(process.execPath, [fileURLToPath(new URL(file, import.meta.url))], {
          env: { ...process.env, ...env },
          stdio: ["ignore", "ignore", "pipe"],
        });
        t.after(() => p.kill("SIGKILL"));
        let said = "";
        p.stderr.on("data", (b: Buffer) => (said += b.toString()));
        const closed = new Promise((resolve) => p.stderr.once("close", resolve));
        assert.equal(await ended(p), 1, said);
        await closed;
        assert.match(said, want);
      });
    }
  });
}
