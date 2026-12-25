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
  // This process has to outlive the binary, to pass on how it ended. A signal from a terminal comes
  // to both, and is sent on all the same: nobody can tell it from one for this process alone, and to
  // botcore the second one means nothing. Windows can't send them on, and gives them to both.
  // They are caught before the binary starts: one in between would end only this process.
  let child;
  const handlers = Object.fromEntries(
    ["SIGINT", "SIGQUIT", "SIGHUP", "SIGTERM"].map((signal) => [
      signal,
      () => {
        if (process.platform !== "win32") child.kill(signal);
      },
    ]),
  );
  for (const [signal, handler] of Object.entries(handlers)) {
    // Windows has no SIGQUIT.
    if (process.platform !== "win32" || signal !== "SIGQUIT") process.on(signal, handler);
  }

  child = spawn(path, process.argv.slice(2), { stdio: "inherit" });
  child.once("error", (err) => fail(new Error(`can't start ${path}: ${err.message}`)));
  child.once("exit", (code, signal) => {
    for (const [name, handler] of Object.entries(handlers)) process.off(name, handler);
    if (signal) process.kill(process.pid, signal);
    else process.exitCode = code ?? 1;
  });
}
