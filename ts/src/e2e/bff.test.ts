// A browser, a BFF and a real botcore. The browser's side is the bundle that a browser would load, run
// in Node, and in a Chromium where there is one.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import * as http from "node:http";
import { createRequire } from "node:module";
import { after, before, describe, test } from "node:test";
import { promisify } from "node:util";

import { Bff, nodeHandler } from "@botcore/sdk/bff";
import type { Grant } from "@botcore/sdk/bff";
import type { Event, Feed, StepText, Update } from "@botcore/sdk/browser";
import { Client } from "@botcore/sdk/client";

import { bundle } from "./bundle.js";
import { bin, listen, skip, text as decode, World } from "./harness.js";

const script = await bundle(`export * from "@botcore/sdk/browser";`, { format: "esm" });
const { Feed: BrowserFeed, readEvents } = (await import(
  `data:text/javascript;base64,${Buffer.from(script).toString("base64")}`
)) as typeof import("@botcore/sdk/browser");

/** Playwright, if somebody has installed it. */
const chromium = ((): Chromium | undefined => {
  try {
    return (createRequire(import.meta.url)("playwright") as { chromium: Chromium }).chromium;
  } catch {
    return undefined;
  }
})();

/** The app's users. The cookie says who somebody is. */
const users: Record<string, Grant> = {
  alice: { scope: ["acme", "alice"], verbs: ["read", "write", "decide"] },
  bob: { scope: ["acme", "bob"], verbs: ["read", "write", "decide"] },
  reader: { scope: ["acme", "alice"], verbs: ["read"] },
  writer: { scope: ["acme", "alice"], verbs: ["write"] },
  decider: { scope: ["acme", "alice"], verbs: ["decide"] },
  stranger: { scope: ["other"], verbs: ["read"] }, // more than the app itself may
};

for (const database of ["postgres", "sqlite"] as const) {
  describe(`a browser on a BFF, with ${database}`, { skip }, () => {
    const world = new World(database);
    const runtime = `bff-${world.id}`;
    let app: Client;
    let base: string;

    /** Runners ask here. "talk" is answered when the test says so. */
    const talking = new Set<http.ServerResponse>();
    const control = http.createServer((req, res) => (req.url === "/talk" ? void talking.add(res) : void res.end()));
    const finish = () => {
      for (const res of talking) res.end();
      talking.clear();
    };

    const server = http.createServer((req, res) => {
      if (req.url?.startsWith("/botcore/")) return handler(req, res);
      res.setHeader("Content-Type", req.url === "/sdk.js" ? "text/javascript" : "text/html");
      res.end(req.url === "/sdk.js" ? script : page);
    });
    let handler: http.RequestListener;
    let bff: Bff;

    before(async () => {
      await world.start({ restarts: true });
      app = new Client({ url: world.url, token: await serviceToken(world) });
      const login = (request: Request) => users[/user=(\w+)/.exec(request.headers.get("Cookie") ?? "")?.[1] ?? ""];
      bff = new Bff({ client: app, login, path: "/botcore" });
      handler = nodeHandler(bff);
      base = await listen(server);
      world.script("runner.js", { BOTCORE_URL: world.url, BOTCORE_TOKEN: world.token, RUNTIME: runtime, TEST_URL: await listen(control) });
    });

    after(async () => {
      await world.stop();
      app?.close();
      for (const s of [server, control]) {
        s.closeAllConnections();
        s.close();
      }
    });

    const as = (user: string) => (url: string, init: RequestInit = {}) => {
      const headers = new Headers(init.headers);
      headers.set("Cookie", `user=${user}`);
      return fetch(base + url, { ...init, headers });
    };
    const post = (user: string, path: string, body: unknown) =>
      as(user)(`/botcore${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const submit = async (user: string, thread: string, text: string): Promise<string> => {
      const response = await post(user, `/threads/${thread}/submit`, { text });
      assert.equal(response.status, 200);
      return ((await response.json()) as { turn: string }).turn;
    };
    const create = (user: string) => app.create({ scope: users[user]!.scope, runtime });

    test("a browser that reloads in the middle of a reply carries on without gaps or repeats", async () => {
      const thread = await create("alice");
      const fetch = as("alice");
      const events = `/botcore/events?thread=${thread}`;

      const first = new Page(new BrowserFeed(events, { fetch, start: "beginning" }));
      const turn = await submit("alice", thread, "talk");
      await first.grow(300);
      // The connection breaks, and the page goes on by itself.
      server.closeAllConnections();
      await first.grow(300);
      // So it does when botcore itself is gone for a while.
      await world.restart();
      await first.grow(300);
      assert.ok(first.early > 0, "no text came before it was stored");
      const { cursor } = first;
      await first.leave();
      assert.equal((await fetch(`/botcore/threads/${thread}/events`).then((r) => r.json() as Promise<{ events: Event[] }>)).events.at(-1)!.type, "step.text");

      // The page is loaded anew. It reads the log and goes on from its cursor.
      const second = new Page(new BrowserFeed(events, { fetch, cursor }));
      second.take(second.feed.add(await readEvents(`/botcore/threads/${thread}/events`, { fetch })));
      // Another one just reads everything from the start.
      const third = new Page(new BrowserFeed(events, { fetch, start: "beginning" }));
      // And one goes on from the cursor with nothing else.
      const rest = new Page(new BrowserFeed(events, { fetch, cursor }));
      for (const p of [second, third, rest]) await p.grow(300);
      finish();
      for (const p of [second, third, rest]) await p.until((u) => u.type === "event" && u.event.type === "turn.ended");
      for (const p of [second, third, rest]) await p.leave();

      const log = await world.events(thread);
      const stored = log.filter((e) => e.type === "step.text").map((e) => (JSON.parse(decode(e.data)) as { text: string }).text).join("");
      const { status, result } = await world.end(thread, turn);
      assert.equal(status, "done");
      assert.equal(stored, result);
      const all = log.map((e) => Number(e.seq));
      for (const p of [second, third]) {
        assert.equal(p.text!.text, stored);
        assert.equal(p.text!.offset, 0);
        assert.deepEqual(p.seqs, all);
      }
      assert.ok(stored.startsWith(first.text!.text));
      assert.deepEqual([...first.seqs, ...rest.seqs], all);
      assert.equal(rest.text!.text, Buffer.from(stored).toString("utf8", rest.text!.offset));
    });

    test("the same in Chromium", { skip: !chromium && "there is no Playwright" }, async () => {
      const thread = await create("alice");
      const browser = await chromium!.launch();
      try {
        const context = await browser.newContext();
        await context.addCookies([{ name: "user", value: "alice", url: base }]);
        const tab = await context.newPage();
        const problems: string[] = [];
        tab.on("pageerror", (err) => problems.push(String(err)));
        await tab.goto(`${base}/#${thread}`);
        const turn = await submit("alice", thread, "talk");
        const longer = (than: number) => tab.waitForFunction(`document.body.innerText.length > ${than}`);
        await longer(300);
        await tab.reload();
        await longer(600);
        await context.setOffline(true);
        await context.setOffline(false);
        server.closeAllConnections();
        await longer(900);
        finish();
        await tab.waitForFunction(`document.title === "done"`);
        const { result } = await world.end(thread, turn);
        assert.equal(await tab.evaluate("document.body.textContent"), result);
        assert.deepEqual(await tab.evaluate("window.seqs"), (await world.events(thread)).map((e) => Number(e.seq)));
        assert.deepEqual(problems, []);
      } finally {
        await browser.close();
      }
    });

    /** Makes a request, and returns the status and the code of the error, if there is one. */
    async function outcome(response: Response): Promise<string> {
      if (response.headers.get("Content-Type") === "text/event-stream") {
        await response.body!.cancel();
        return "200";
      }
      const { error } = (await response.json()) as { error?: { code: string } };
      return [response.status, error?.code].filter(Boolean).join(" ");
    }

    test("a user can do what the login's grant says, and nothing else", async () => {
      const thread = await create("alice");
      const turn = await submit("alice", thread, "ask");
      await world.until("the question", async () => (await world.events(thread)).find((e) => e.type === "turn.parked"));

      const requests = {
        page: (user: string) => as(user)(`/botcore/threads/${thread}/events`),
        follow: (user: string) => as(user)(`/botcore/events?thread=${thread}`),
        "follow all": (user: string) => as(user)("/botcore/events?under=acme%2Falice"),
        "follow the tenant": (user: string) => as(user)("/botcore/events?under=acme"),
        "follow one's own": (user: string) => as(user)("/botcore/events"),
        submit: (user: string) => post(user, `/threads/${thread}/submit`, { text: "echo", scope: ["acme"], grant: "read,write,decide;acme" }),
        "cancel the turn": (user: string) => post(user, `/turns/${turn}/cancel`, {}),
        "cancel the thread": (user: string) => post(user, `/threads/${thread}/cancel`, { tree: true }),
        answer: (user: string) => post(user, `/threads/${thread}/answer`, { turn, key: "deploy", answer: "yes" }),
      };
      const got: Record<string, Record<string, string>> = {};
      for (const user of ["bob", "reader", "writer", "decider", "stranger", "nobody"]) {
        got[user] = {};
        for (const [name, request] of Object.entries(requests)) {
          // What works would end the turn that the others are tried on.
          if ((user === "writer" && name.startsWith("cancel")) || (user === "decider" && name === "answer")) continue;
          got[user][name] = await outcome(await request(user));
        }
      }
      const all = (value: string): Record<string, string> => Object.fromEntries(Object.keys(requests).map((name) => [name, value]));
      const { "cancel the turn": _t, "cancel the thread": _c, ...writer } = all("403 denied");
      const { answer: _a, ...decider } = all("403 denied");
      assert.deepEqual(got, {
        bob: { ...all("404 not_found"), "follow all": "403 denied", "follow the tenant": "403 denied", "follow one's own": "200" },
        reader: { ...all("403 denied"), page: "200", follow: "200", "follow all": "200", "follow one's own": "200" },
        writer: { ...writer, submit: "200" },
        decider,
        stranger: all("403 denied"),
        nobody: all("401 denied"),
      });
      assert.equal(await outcome(await requests.answer("decider")), "200");
      const { status, result } = await world.end(thread, turn);
      assert.deepEqual([status, result], ["done", { answer: "yes" }]);
      assert.equal(await outcome(await requests["cancel the thread"]("writer")), "200");
    });

    test("only the administrator is told the refs of a bot", async () => {
      const admin = new Client({ url: world.url, token: world.token });
      const name = `bot-${world.id}`;
      await admin.putBot({ name, runtime, refs: { box: "hidden" } });
      const alice = await bff.client(new Request("http://app/", { headers: { Cookie: "user=alice" } }));
      assert.deepEqual(await alice!.getBot(name), { name, version: 1, runtime, refs: {} });
      assert.deepEqual((await app.getBot(name)).refs, {});
      assert.deepEqual((await admin.getBot(name)).refs, { box: "hidden" });
      admin.close();
    });

    test("a feed has only what the user may read, and ends when its thread is deleted", async () => {
      const [hers, his] = [await create("alice"), await create("bob")];
      const feed = new BrowserFeed("/botcore/events", { fetch: as("bob"), start: "beginning" });
      const page = new Page(feed);
      await submit("alice", hers, "echo");
      await submit("bob", his, "echo");
      await page.until((u) => u.type === "event" && u.event.thread === his && u.event.type === "turn.ended");
      assert.ok(page.events.every((e) => e.thread !== hers));
      await page.leave();

      const one = new Page(new BrowserFeed(`/botcore/events?thread=${his}`, { fetch: as("bob") }));
      await one.until((u) => u.type === "checkpoint" && u.live);
      await app.delete(his);
      await assert.rejects(one.until(() => false), { name: "RequestError", code: "not_found" });
    });
  });
}

/** What a page that shows one reply does with a feed. */
class Page {
  readonly events: Event[] = [];
  text: StepText | undefined;
  /** How often text came before it was stored. */
  early = 0;
  cursor = "";
  readonly #updates: AsyncIterator<Update>;

  constructor(readonly feed: Feed) {
    this.#updates = feed[Symbol.asyncIterator]();
  }

  get seqs(): number[] {
    return this.events.map((e) => e.seq);
  }

  take(updates: Update[]): void {
    for (const u of updates) {
      this.cursor = u.cursor;
      if (u.type === "event") this.events.push(u.event);
      if (u.type === "text") this.early++;
      if (u.type !== "event" && u.type !== "text") continue;
      if (!u.text) continue;
      assert.ok(u.text.text.startsWith(this.text?.text ?? ""), "the text changed where it was read already");
      this.text = u.text;
    }
  }

  async until(done: (u: Update) => boolean): Promise<void> {
    for (;;) {
      const { value } = (await this.#updates.next()) as { value: Update };
      this.take([value]);
      if (done(value)) return;
    }
  }

  /** Reads until the text is longer by this much. */
  grow(by: number): Promise<void> {
    const size = this.text?.text.length ?? 0;
    return this.until(() => (this.text?.text.length ?? 0) >= size + by);
  }

  async leave(): Promise<void> {
    await this.#updates.return!();
  }
}

/** The app's token: it may do anything in one tenant. */
async function serviceToken(world: World): Promise<string> {
  const args = ["token", "create", "service", "--scope", "acme", "--verbs", "read,write,decide", "--json"];
  const env = { ...process.env, ...world.env };
  const { stdout } = await promisify(execFile)(bin, args, { env });
  return (JSON.parse(stdout) as { token: string }).token;
}

/** A page that shows one reply. It keeps its cursor over a reload, and reads the log for the rest. */
const page = `<!doctype html><title>reply</title><body></body><script type="module">
  const { Feed, readEvents } = await import(location.origin + "/sdk.js");
  const thread = location.hash.slice(1);
  window.seqs = [];
  const feed = new Feed("/botcore/events?thread=" + thread, { cursor: sessionStorage.cursor });
  const show = (update) => {
    if (update.type === "event") {
      window.seqs.push(update.event.seq);
      if (update.event.type === "turn.ended") document.title = "done";
    }
    if (update.text) document.body.textContent = update.text.text;
  };
  let loaded = false;
  for await (const update of feed) {
    if (!loaded) {
      loaded = true;
      feed.add(await readEvents("/botcore/threads/" + thread + "/events")).forEach(show);
    }
    show(update);
    sessionStorage.cursor = update.cursor;
  }
</script>`;

/** The little of Playwright that is used here. The package doesn't depend on it. */
interface Tab {
  on(event: "pageerror", fn: (err: Error) => void): void;
  goto(url: string): Promise<unknown>;
  reload(): Promise<unknown>;
  waitForFunction(script: string): Promise<unknown>;
  evaluate(script: string): Promise<unknown>;
}
interface Chromium {
  launch(): Promise<{
    newContext(): Promise<{
      addCookies(cookies: object[]): Promise<void>;
      setOffline(offline: boolean): Promise<void>;
      newPage(): Promise<Tab>;
    }>;
    close(): Promise<void>;
  }>;
}
