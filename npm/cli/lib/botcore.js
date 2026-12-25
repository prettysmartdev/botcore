#!/usr/bin/env node
// Runs the botcore binary with the same arguments, terminal and exit code. If the install could
// not fetch it, it is fetched now.

import { spawn } from "node:child_process";

import { binary } from "./binary.js";

const fail = (err) => {
  console.error(`botcore: ${err.message}`);
  process.exitCode = 1;
};

try {
  start(await binary((text) => console.error(`botcore: ${text}`)));
} catch (err) {
  fail(err);
}

function start(path) {
  const child = spawn(path, process.argv.slice(2), { stdio: "inherit" });

  // This process has to outlive the binary, to pass on how it ended. A terminal sends its signals
  // to both, so what comes from there is not sent on. Windows has no other ones that can be.
  const handlers = Object.fromEntries(
    ["SIGINT", "SIGQUIT", "SIGHUP", "SIGTERM"].map((signal) => [
      signal,
      () => {
        const fromTerminal = process.platform === "win32" || (process.stdin.isTTY && (signal === "SIGINT" || signal === "SIGQUIT"));
        if (!fromTerminal) child.kill(signal);
      },
    ]),
  );
  for (const [signal, handler] of Object.entries(handlers)) {
    // Windows has no SIGQUIT.
    if (process.platform !== "win32" || signal !== "SIGQUIT") process.on(signal, handler);
  }

  child.once("error", (err) => fail(new Error(`can't start ${path}: ${err.message}`)));
  child.once("exit", (code, signal) => {
    for (const [name, handler] of Object.entries(handlers)) process.off(name, handler);
    if (signal) process.kill(process.pid, signal);
    else process.exitCode = code ?? 1;
  });
}
