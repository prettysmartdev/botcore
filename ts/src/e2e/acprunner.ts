// The ACP runner that acp.test.ts starts and kills. It does what the Go one, example/cmd/acprunner,
// does, and is told what to do by the same variables:
//
//   BOTCORE_URL, BOTCORE_TOKEN  the botcore instance
//   EXAMPLE_ACP_COMMAND         starts the agent; arguments are separated by spaces
//   EXAMPLE_ACP_ROOT            the directory for the threads' workspaces
//   EXAMPLE_ACP_SHARED          storage that every runner can reach, for copies of the workspaces,
//                               or empty
//   EXAMPLE_ACP_HOST            set by the check of real agents instead of the command and the
//                               root; see example/acp_real_test.go

import { cp, mkdir, mkdtemp, rm } from "node:fs/promises";
import { join, relative } from "node:path";

import { acp, Dir } from "@botcore/sdk/acp";
import type { Workspace } from "@botcore/sdk/acp";
import { run } from "@botcore/sdk/runtime";
import type { Runtime } from "@botcore/sdk/runtime";

import "./orphan.js";

const { BOTCORE_URL = "", BOTCORE_TOKEN = "", ...rest } = process.env;
const { EXAMPLE_ACP_COMMAND = "", EXAMPLE_ACP_ROOT = "", EXAMPLE_ACP_SHARED: shared, EXAMPLE_ACP_HOST: host } = rest;

const local = new Dir(host ? (JSON.parse(host) as Host).Root : EXAMPLE_ACP_ROOT);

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

/** A Host of sdk/acp/realagent, as JSON. */
interface Host {
  Agent: { Name: string; Command: string[]; AuthMethod: string };
  Root: string;
  Home: string;
  PID: string;
}

/** Does what Host.Runtime of sdk/acp/realagent does. */
function real({ Agent: { Name: name, Command, AuthMethod: authMethod }, Home, PID }: Host): Runtime {
  const env = Object.fromEntries(Object.entries(rest).filter(([name]) => !/^(XDG_|BOTCORE_)/.test(name)));
  return acp({
    name, authMethod, workspace: local,
    command: ["/bin/sh", "-c", `echo $$ > "$0" && exec "$@"`, PID, ...Command],
    env: { ...env, HOME: Home },
  });
}

const agent = host ? real(JSON.parse(host) as Host) : acp({
  name: "acp",
  command: EXAMPLE_ACP_COMMAND.split(" ").filter(Boolean),
  env: rest, // the agent runs commands of its own, so it doesn't get botcore's token
  workspace: shared ? copies(shared) : local,
});

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());
await run({ url: BOTCORE_URL, token: BOTCORE_TOKEN, runtimes: [agent], signal: stop.signal });
