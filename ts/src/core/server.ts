/**
 * Throws unless this is a server. Bundlers take the `browser` entry of
 * package.json, which throws by itself. This catches the ones that don't.
 */
export function serverOnly(part: string): void {
  const process = (globalThis as { process?: { versions?: { node?: string } } }).process;
  if (!process?.versions?.node) refuse(part);
}

/** Says why a part of the SDK can't be used in a browser. */
export function refuse(part: string): never {
  throw new Error(
    `@botcore/sdk/${part} holds a service token and runs on a server only. ` +
      `Don't import it in code for a browser: send the browser's requests to your own backend.`,
  );
}
