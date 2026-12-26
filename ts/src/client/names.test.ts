import assert from "node:assert/strict";
import { after, test } from "node:test";

import { BotcoreError } from "../core/index.js";
import { Server, unreachable } from "../wiretest/index.js";
import { Client } from "./index.js";

test("list tenants and runtimes", async () => {
  const s = await Server.start();
  const c = new Client({ url: s.url, token: "secret" });
  after(() => Promise.all([c.close(), s.close()]));
  const [acme, globex, initech] = [{ id: "t_1", name: "acme" }, { id: "t_2", name: "globex" }, { id: "t_3", name: "initech" }] as const;
  const [echo, helper, slow] = [{ id: "r_1", name: "echo" }, { id: "r_2", name: "helper" }, { id: "r_3", name: "slow" }] as const;
  s.names = { tenants: [acme, globex, initech], runtimes: [echo, helper, slow] };

  s.failNext("listTenants", unreachable); // repeating it is safe
  assert.deepEqual(await c.listTenants({}, { limit: 1 }), { tenants: [acme], next: "1" });
  s.failNext("listRuntimes", unreachable);
  assert.deepEqual(await c.listRuntimes({ ids: ["r_3", "r_9"] }), { runtimes: [slow], next: "" });
  assert.deepEqual(s.nameLists, [
    { call: "listTenants", ids: [], limit: 1, page: "" },
    { call: "listRuntimes", ids: ["r_3", "r_9"], limit: 0, page: "" },
  ]);
  await assert.rejects(c.listTenants({}, { limit: 1.5 }), { code: "invalid" });
  await assert.rejects(c.listRuntimes({}, { limit: 1.5 }), { code: "invalid" });

  const ids = ["t_1", "t_2", "t_3"];
  const all = [];
  for await (const tenant of c.allTenants({ ids })) all.push(tenant);
  for await (const runtime of c.allRuntimes()) all.push(runtime);
  assert.deepEqual(all, [acme, globex, initech, echo, helper, slow]);
  // The filter goes along with each page.
  assert.deepEqual(s.nameLists[3], { call: "listTenants", ids, limit: 0, page: "2" });

  s.failNext("listTenants", new BotcoreError("denied"));
  await assert.rejects(c.allTenants().next(), { code: "denied" });
  s.failNext("listRuntimes", new BotcoreError("denied"));
  await assert.rejects(c.allRuntimes().next(), { code: "denied" });
  const reason = new Error("enough");
  await assert.rejects(c.allTenants({}, { signal: AbortSignal.abort(reason) }).next(), reason);
  await assert.rejects(c.allRuntimes({}, { signal: AbortSignal.abort(reason) }).next(), reason);
});
