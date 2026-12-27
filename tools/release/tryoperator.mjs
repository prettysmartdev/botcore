// Checks an image of the operator without a cluster: that it starts, says what it was built from and
// doesn't run as root.
//
// Usage: node tryoperator.mjs <image> [<version> <commit>], which the image then has to be

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";

import { checkStamp } from "./stamp.mjs";

const [image, version, commit] = process.argv.slice(2);
const docker = (...args) => execFileSync("docker", args, { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] }).trim();

// As strict as the pods that it runs in.
const strict = ["run", "--rm", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges"];
console.log(docker(...strict, image, "version"));
if (version) checkStamp(docker(...strict, image, "version", "--json"), version, commit);
assert.match(docker("inspect", "--format", "{{.Config.User}}", image), /^[1-9]\d*:[1-9]\d*$/, "it must not run as root");
console.log(`${image} starts`);
