// The parts hold a service token, so they must not work in a browser.

import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import vm from "node:vm";

import { build } from "esbuild";
import type { BuildOptions } from "esbuild";

const root = fileURLToPath(new URL("../..", import.meta.url));
const refusal = (part: string) => new RegExp(`^(Error: )?@botcore/sdk/${part} holds a service token and runs on a server only`);

async function bundle(contents: string, options: BuildOptions = {}): Promise<string> {
  const stdin = { contents, resolveDir: root };
  const out = await build({ stdin, bundle: true, write: false, platform: "browser", logLevel: "silent", ...options });
  return out.outputFiles![0]!.text;
}

/** Runs a script where there is no Node, as in a browser. */
function inBrowser(script: string): void {
  try {
    vm.runInNewContext(script, {});
  } catch (err) {
    throw new Error(String(err)); // an Error of the other context is not one of ours
  }
}

for (const [part, name] of [["runtime", "run"], ["runtimetest", "start"], ["openresponses", "openResponses"], ["acp", "acp"]] as const) {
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
