// Packs the Helm charts as a release has them, with the version of the release and its commit in
// Chart.yaml. The same input gives the same bytes. Helm isn't needed for it.
//
// Usage: node chart.mjs <version> <commit> <directory for the .tgz files>

import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { archive } from "./pack.mjs";
import { versionOf } from "./tag.mjs";

/** The charts, by their names, which are also those of their directories. */
export const charts = ["botcore", "botcore-agent-hosts"];

/** Chart.yaml with that version, for the chart and for what it installs, and with the commit. */
export function stamped(text, number, commit) {
  if (!/^[0-9a-f]{40}$/.test(commit ?? "")) throw new Error("it needs the whole commit");
  let out = text;
  for (const [line, to] of [
    [/^version: .*$/gm, `version: ${number}`],
    [/^appVersion: .*$/gm, `appVersion: ${number}`],
    // Helm puts it into the manifest at the registry, where publish.mjs looks for it.
    [/^annotations:$/gm, `annotations:\n  org.opencontainers.image.revision: ${commit}`],
  ]) {
    if (out.match(line)?.length !== 1) throw new Error(`Chart.yaml doesn't have one line like ${line.source}`);
    out = out.replace(line, to);
  }
  return out;
}

/** The files of a chart, without its tests, as archive takes them. */
function files(chart, number, commit) {
  const from = fileURLToPath(new URL(`../../deploy/chart/${chart}/`, import.meta.url));
  const names = readdirSync(from, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name).slice(from.length).replaceAll("\\", "/"))
    .filter((name) => !name.startsWith("ci/") && name !== ".helmignore")
    .sort((a, b) => (b === "Chart.yaml") - (a === "Chart.yaml") || (a < b ? -1 : 1));
  return names.map((name) => {
    const data = readFileSync(join(from, name));
    return [`${chart}/${name}`, name === "Chart.yaml" ? Buffer.from(stamped(data.toString(), number, commit)) : data, 0o644];
  });
}

export function packChart(version, commit, chart = "botcore") {
  return archive([...files(chart, versionOf(version), commit), [`${chart}/LICENSE`, readFileSync(new URL("../../LICENSE", import.meta.url)), 0o644]]);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [version, commit, to] = process.argv.slice(2);
  mkdirSync(to, { recursive: true });
  for (const chart of charts) writeFileSync(join(to, `${chart}-${versionOf(version)}.tgz`), packChart(version, commit, chart));
}
