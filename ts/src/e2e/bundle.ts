import { fileURLToPath } from "node:url";

import { build } from "esbuild";
import type { BuildOptions } from "esbuild";

/** The package's own directory. */
export const root = fileURLToPath(new URL("../..", import.meta.url));

/** Bundles a script for a browser. An import that only Node has fails. */
export async function bundle(contents: string, options: BuildOptions = {}): Promise<string> {
  const stdin = { contents, resolveDir: root };
  const out = await build({ stdin, bundle: true, write: false, platform: "browser", logLevel: "silent", ...options });
  return out.outputFiles![0]!.text;
}
