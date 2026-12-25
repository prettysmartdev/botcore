// Packs binaries as a release has them: one .tar.gz for each system and processor, and their
// SHA-256 in checksums.txt. The same input gives the same bytes, so a release can be repeated.
//
// Usage: node pack.mjs <directory with <os>_<arch>/botcore> <directory for the archives>

import { createHash } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";

/** Returns a .tar.gz of files, given as [name, data, mode]. */
export function archive(files) {
  const parts = files.flatMap(([name, data, mode]) => {
    const header = Buffer.alloc(512);
    const octal = (value, at, length) => header.write(`${value.toString(8).padStart(length - 1, "0")}\0`, at);
    header.write(name, 0);
    octal(mode, 100, 8);
    octal(0, 108, 8); // the user and the group
    octal(0, 116, 8);
    octal(data.length, 124, 12);
    octal(0, 136, 12); // the time, which must not be that of the build
    header.fill(" ", 148, 156);
    header.write("0", 156);
    header.write("ustar\0" + "00", 257);
    octal(header.reduce((sum, byte) => sum + byte, 0), 148, 7);
    return [header, data, Buffer.alloc((512 - (data.length % 512)) % 512)];
  });
  return gzipSync(Buffer.concat([...parts, Buffer.alloc(1024)]), { level: 9 });
}

/** Packs each directory in `from` and writes checksums.txt beside the archives. */
export function pack(from, to) {
  const licence = readFileSync(new URL("../../LICENSE", import.meta.url));
  mkdirSync(to, { recursive: true });
  const sums = readdirSync(from).sort().map((target) => {
    const [binary] = readdirSync(join(from, target));
    const packed = archive([[binary, readFileSync(join(from, target, binary)), 0o755], ["LICENSE", licence, 0o644]]);
    const name = `${basename(binary, ".exe")}_${target}.tar.gz`;
    writeFileSync(join(to, name), packed);
    return `${createHash("sha256").update(packed).digest("hex")}  ${name}\n`;
  });
  if (sums.length === 0) throw new Error(`nothing to pack in ${from}`);
  writeFileSync(join(to, "checksums.txt"), sums.join(""));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) pack(process.argv[2], process.argv[3]);
