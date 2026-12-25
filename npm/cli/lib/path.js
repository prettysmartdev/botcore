// Prints the path of the botcore binary, for a program that wants to start it without the launcher
// in between. If it isn't there yet, it is fetched and checked first, as the launcher does.

import { binary } from "./binary.js";

try {
  console.log(await binary((text) => console.error(`botcore: ${text}`)));
} catch (err) {
  console.error(`botcore: ${err.message}`);
  process.exitCode = 1;
}
