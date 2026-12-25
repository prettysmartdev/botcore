// Runs an image as the documentation says, with a volume, and makes a call to its botcore. Then
// starts another container on the volume, which has to find what the first one stored.
//
// Usage: node tryimage.mjs <image> [<version> <commit>], which the image then has to be

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

import { checkStamp } from "./stamp.mjs";

const [image, version, commit] = process.argv.slice(2);
const name = `botcore-try-${randomBytes(4).toString("hex")}`;
const docker = (...args) => execFileSync("docker", args, { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] }).trim();

/** Runs botcore dev in a container, and calls use with a function that calls it. */
async function dev(use) {
  docker("run", "--detach", "--name", name, "--publish", "127.0.0.1::8080", "--volume", `${name}:/data`,
    image, "dev", "--listen", "0.0.0.0", "--unsafe-listen", "--port", "8080");
  try {
    const url = `http://${docker("port", name, "8080/tcp")}`;
    const call = async (method, body) => {
      const answer = await fetch(`${url}/botcore.v1.ClientService/${method}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", "Botcore-Protocol-Version": "2", Authorization: "Bearer botcore-dev-token-not-a-secret" },
        body: JSON.stringify(body),
      });
      assert.equal(answer.status, 200, await answer.clone().text());
      return answer.json();
    };
    for (let tries = 1; !(await fetch(url).catch(() => undefined)); tries++) {
      assert.ok(tries < 100, `it doesn't answer:\n${docker("logs", name)}`);
      await sleep(100);
    }
    await use(call);
    docker("stop", "--time", "20", name);
    assert.equal(docker("inspect", "--format", "{{.State.ExitCode}}", name), "0");
  } catch (err) {
    execFileSync("docker", ["logs", name], { stdio: "inherit" });
    throw err;
  } finally {
    docker("rm", "--force", name);
  }
}

console.log(docker("run", "--rm", image, "version"));
if (version) checkStamp(docker("run", "--rm", image, "version", "--json"), version, commit);
assert.match(docker("inspect", "--format", "{{.Config.User}}", image), /^[1-9]\d*:[1-9]\d*$/, "it must not run as root");
try {
  let thread;
  await dev(async (call) => ({ threadId: thread } = await call("CreateThread", { scope: ["demo"], runtime: "echo" })));
  await dev((call) => call("ListEvents", { threadId: thread }));
} finally {
  docker("volume", "rm", "--force", name);
}
console.log(`${image} works`);
