// The parts that hold a service token must not work in a browser, and the one that is for browsers must.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { test } from "node:test";
import { promisify } from "node:util";
import vm from "node:vm";

import { build } from "esbuild";

import { bundle, root } from "./bundle.js";

const refusal = (part: string) => new RegExp(`^(Error: )?@botcore/sdk/${part} holds a service token and runs on a server only`);

/** Runs a script where there is no Node, as in a browser. */
function inBrowser(script: string): void {
  try {
    vm.runInNewContext(script, {});
  } catch (err) {
    throw new Error(String(err)); // an Error of the other context is not one of ours
  }
}

for (const [part, name] of [["runtime", "run"], ["runtimetest", "start"], ["testing", "startBotcore"], ["openresponses", "openResponses"], ["acp", "acp"], ["client", "Client"], ["bff", "Bff"]] as const) {
  test(`/${part} throws on import in a browser build`, async () => {
    const script = await bundle(`import { ${name} } from "@botcore/sdk/${part}"; globalThis.used = ${name};`);
    assert.throws(() => inBrowser(script), { message: refusal(part) });
    // Nothing of the part itself is in the bundle.
    assert.ok(script.length < 3000, `${script.length} bytes`);
  });

  test(`/${part} throws where a bundler ignores the browser entry`, async () => {
    // The guard comes before everything else of the part; scripts/layers.mjs sees to that.
    const script = await bundle(`import "./dist/guard/${part}.js";`);
    assert.throws(() => inBrowser(script), { message: refusal(part) });
  });

  test(`/${part} has the same names in a browser build`, async () => {
    // So that the import fails with our error and not with the bundler's.
    const { metafile } = await build({
      entryPoints: [`${root}/dist/browser/${part}.js`], bundle: true, write: false, metafile: true, format: "esm", logLevel: "silent",
    });
    const names = Object.values(metafile.outputs)[0]!.exports;
    const real = (await import(`@botcore/sdk/${part}`)) as object;
    assert.deepEqual([...names].sort(), Object.keys(real).sort());
  });

  test(`/${part} throws under the browser condition of Node`, async () => {
    const script = `import("@botcore/sdk/${part}").catch((err) => { console.log(err.message); })`;
    const { stdout } = await promisify(execFile)(process.execPath, ["--conditions=browser", "-e", script], { cwd: root });
    assert.match(stdout, refusal(part));
  });
}

test("/browser works in a browser, and has no token", async () => {
  const contents = `import * as browser from "@botcore/sdk/browser"; globalThis.browser = browser;`;
  const { metafile, outputFiles } = await build({
    stdin: { contents, resolveDir: root }, bundle: true, write: false, metafile: true, platform: "browser", logLevel: "silent",
  });
  const script = outputFiles[0]!.text;
  // It is made of itself and of core. Neither the client nor what the client needs is in it.
  for (const file of Object.keys(metafile.inputs)) assert.match(file, /^(<stdin>|dist\/(browser|core)\/)/);
  assert.doesNotMatch(script, /token|Bearer|Authorization/i);
  assert.ok(script.length < 40_000, `${script.length} bytes`);

  // Only what every browser has.
  const globals = { TextEncoder, TextDecoder, AbortController, AbortSignal, Headers, Response, setTimeout, clearTimeout, performance };
  const answer = `id: 1.1\nevent: event\ndata: {"thread":"t","seq":1,"type":"x","data":{"n":1},"time":"2026-12-24T06:53:31.042Z"}\n\n`;
  const fetch = () => Promise.resolve(new Response(answer, { headers: { "Content-Type": "text/event-stream" } }));
  const context = vm.createContext({ ...globals, fetch });
  const read = `(async () => {
    const feed = new browser.Feed("/events");
    for await (const update of feed) return JSON.stringify([feed.cursor, update.event.type, update.event.data]);
  })()`;
  vm.runInContext(script, context);
  assert.equal(await vm.runInContext(read, context), `["1.1","x",{"n":1}]`);
});
