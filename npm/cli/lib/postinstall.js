// Fetches the binary when the package is installed, so that the first start is quick. It runs
// nothing of what it fetched.

import { binary, Unreachable } from "./binary.js";

const say = (text) => console.error(`@botcore/cli: ${text}`);
try {
  await binary(say);
} catch (err) {
  say(err.message);
  // Without a network, the first `npx botcore` tries again. An install shouldn't fail for that.
  if (err instanceof Unreachable) say("the first start of botcore will try again");
  else process.exitCode = 1;
}
