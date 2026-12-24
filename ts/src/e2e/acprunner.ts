// The ACP runner that acp.test.ts starts and kills. It does what the Go one, example/cmd/acprunner,
// does, and is told what to do by the same variables:
//
//   BOTCORE_URL, BOTCORE_TOKEN  the botcore instance
//   EXAMPLE_ACP_COMMAND         starts the agent; arguments are separated by spaces
//   EXAMPLE_ACP_ROOT            the directory for the threads' workspaces
//   EXAMPLE_ACP_SHARED          storage that every runner can reach, for copies of the workspaces,
//                               or empty

import { cp, mkdir, mkdtemp, rm } from "node:fs/promises";
import { join, relative } from "node:path";

import { acp, Dir } from "@botcore/sdk/acp";
import type { Workspace } from "@botcore/sdk/acp";
import { run } from "@botcore/sdk/runtime";

const { BOTCORE_URL = "", BOTCORE_TOKEN = "", ...rest } = process.env;
const { EXAMPLE_ACP_COMMAND = "", EXAMPLE_ACP_ROOT = "", EXAMPLE_ACP_SHARED: shared } = rest;

const local = new Dir(EXAMPLE_ACP_ROOT);

/** Lets a thread move between machines with its files. Only the copy counts. */
const copies = (shared: string): Workspace => ({
  async open(thread) {
    await local.delete(thread);
    const place = await local.open(thread);
    const ref = thread.refs.workspace;
    if (!ref) return place;
    await cp(join(shared, ref.value), place.dir, { recursive: true });
    return { ...place, asOf: ref.seq };
  },
  async save(thread, place) {
    await mkdir(join(shared, thread.id), { recursive: true });
    const to = await mkdtemp(join(shared, thread.id, "copy-"));
    await cp(place.dir, to, { recursive: true });
    return { workspace: relative(shared, to) };
  },
  async delete(thread) {
    await local.delete(thread);
    await rm(join(shared, thread.id), { recursive: true, force: true });
  },
});

const agent = acp({
  name: "acp",
  command: EXAMPLE_ACP_COMMAND.split(" ").filter(Boolean),
  env: rest, // the agent runs commands of its own, so it doesn't get botcore's token
  workspace: shared ? copies(shared) : local,
});

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await run({ url: BOTCORE_URL, token: BOTCORE_TOKEN, runtimes: [agent], signal: stop.signal });
