// Fetches the binary when the package is installed, so that the first start is quick. It runs
// nothing of what it fetched.

import { binary, WrongChecksum } from "./binary.js";

const say = (text) => console.error(`@botcore/cli: ${text}`);
try {
  await binary(say);
} catch (err) {
  say(err.message);
  // A project has more than botcore, so only this fails its install. Anything else is for the
  // first start to say again, if there is one.
  if (err instanceof WrongChecksum) process.exitCode = 1;
  else say("botcore isn't there yet; its first start tries again");
}
