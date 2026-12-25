// Finds the botcore binary for this machine, and fetches it from the GitHub release if it isn't
// there. What is fetched has to have the checksum that this package came with.

import { createHash, randomBytes } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, open, readFile, rename, rm } from "node:fs/promises";
import https from "node:https";
import { dirname, join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";

const home = fileURLToPath(new URL("..", import.meta.url));
const releases = "https://github.com/prettysmartdev/botcore/releases/download";

const systems = { linux: "linux", darwin: "darwin", win32: "windows" };
const processors = { x64: "amd64", arm64: "arm64" };

// Far more than a release has. It only keeps a wrong answer from filling the memory.
const largest = 300 << 20;

/** The network failed. Trying again later can help, unlike with any other error here. */
export class Unreachable extends Error {}

/** The name of the release's archive for a machine. */
export function archiveFor(platform = process.platform, arch = process.arch) {
  if (!Object.hasOwn(systems, platform) || !Object.hasOwn(processors, arch)) {
    throw new Error(
      `there is no botcore for ${platform} on ${arch}. There is one for Linux, macOS and Windows on x64 and arm64. ` +
        `Elsewhere, build it: go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest`,
    );
  }
  return `botcore_${systems[platform]}_${processors[arch]}.tar.gz`;
}

/** Where archives come from, and the checksums that they must have. */
function source() {
  // Only for botcore's own tests: a directory with archives and their checksums.txt. It stands
  // for a release that isn't there yet, and what it has is checked in the same way.
  const local = process.env.BOTCORE_TEST_CLI_RELEASE;
  if (local) {
    const dir = local.startsWith("file:") ? fileURLToPath(local) : local;
    const lines = readFileSync(join(dir, "checksums.txt"), "utf8").split(/\r?\n/).filter(Boolean);
    return {
      sums: Object.fromEntries(lines.map((line) => line.split(/ [ *]/).reverse())),
      read: (name) => readFile(join(dir, name)),
    };
  }
  const { version } = JSON.parse(readFileSync(join(home, "package.json"), "utf8"));
  return {
    sums: JSON.parse(readFileSync(join(home, "checksums.json"), "utf8")),
    read: (name) => fetchRetrying(`${releases}/v${version}/${name}`),
  };
}

/** Returns the path of the binary. It says so with `say` if it has to fetch it. */
export async function binary(say = () => {}) {
  const archive = archiveFor();
  const { sums, read } = source();
  const sum = Object.hasOwn(sums, archive) ? sums[archive] : "";
  if (!/^[0-9a-f]{64}$/.test(sum)) {
    throw new Error(`this copy of @botcore/cli has no checksum for ${archive}, so it fetches nothing. Install it from npm`);
  }
  // The checksum is part of the path, so a binary of another version is never taken for this one.
  const name = process.platform === "win32" ? "botcore.exe" : "botcore";
  const path = join(home, "vendor", sum.slice(0, 16), name);
  if (existsSync(path)) return path;

  say(`fetching ${archive}`);
  const packed = await read(archive);
  verify(archive, packed, sum);
  await place(path, unpack(packed, name));
  return path;
}

/** Throws unless data has the checksum. */
export function verify(name, data, sum) {
  const got = createHash("sha256").update(data).digest("hex");
  if (got !== sum) {
    throw new Error(`${name} is not what was released, so it was thrown away: its SHA-256 is ${got} and has to be ${sum}`);
  }
}

/** Returns one file of a .tar.gz. */
export function unpack(packed, name) {
  const tar = gunzipSync(packed);
  for (let at = 0; at + 512 <= tar.length && tar[at] !== 0; ) {
    const field = (from, length) => tar.toString("latin1", at + from, at + from + length).replace(/\0.*$/s, "");
    const size = parseInt(field(124, 12), 8);
    const start = at + 512;
    if (field(0, 100) === name) return tar.subarray(start, start + size);
    at = start + Math.ceil(size / 512) * 512;
  }
  throw new Error(`the archive has no ${name}`);
}

/** Writes a program so that it is there complete or not at all, also if two do it at once. */
async function place(path, data) {
  const temporary = `${path}.${randomBytes(6).toString("hex")}`;
  try {
    await mkdir(dirname(path), { recursive: true });
    const file = await open(temporary, "wx", 0o755);
    try {
      await file.writeFile(data);
      await file.sync();
    } finally {
      await file.close();
    }
    await rename(temporary, path);
  } catch (err) {
    await rm(temporary, { force: true });
    if (existsSync(path)) return; // Windows doesn't replace a program that another process has placed and runs
    throw new Error(`can't store the binary: ${err.message}. Run "npm rebuild @botcore/cli" as the user who installed it`);
  }
}

/** Fetches a file, and tries again if the network fails. */
async function fetchRetrying(url) {
  for (let tries = 1; ; tries++) {
    try {
      return await download(url);
    } catch (err) {
      if (!(err instanceof Unreachable) || tries === 3) throw err;
      await sleep(1000 * tries);
    }
  }
}

/** Fetches a file over HTTPS and nothing else, also after a redirect. */
export async function download(url, get = https.get) {
  for (let hops = 0; hops <= 5; hops++) {
    if (new URL(url).protocol !== "https:") throw new Error(`refused to fetch ${url}: it is not https`);
    const { status, location, body } = await request(url, get);
    if (status === 200) return body;
    if (status >= 300 && status < 400 && location) {
      url = new URL(location, url).href;
      continue;
    }
    const problem = `${new URL(url).host} answered with status ${status} for ${url.split("?")[0]}`;
    throw status >= 500 || status === 429 || status === 408 ? new Unreachable(problem) : new Error(problem);
  }
  throw new Error(`too many redirects, the last one to ${new URL(url).host}`);
}

function request(url, get) {
  return new Promise((resolve, reject) => {
    const fail = (err) => reject(new Unreachable(`can't reach ${new URL(url).host}: ${err.message || err.code}`));
    // Node versions that don't know proxyEnv connect directly.
    const agent = new https.Agent({ proxyEnv: process.env });
    const req = get(url, { agent, headers: { "User-Agent": "botcore-cli" }, timeout: 30_000 }, (res) => {
      const parts = [];
      let size = 0;
      res.on("data", (part) => {
        size += part.length;
        if (size > largest) req.destroy(new Error("the answer is too large"));
        else parts.push(part);
      });
      res.once("error", fail);
      res.once("end", () => resolve({ status: res.statusCode, location: res.headers.location, body: Buffer.concat(parts) }));
    });
    req.once("timeout", () => req.destroy(new Error("nothing came for 30 seconds")));
    req.once("error", fail);
  });
}
