import { custom, run } from "@botcore/sdk/runtime";

const echo = custom("echo", { replay: true }, async (turn) => {
  await turn.step("reply", "pure", (step) => {
    step.text(`You said: ${turn.input[0]?.text}`); // call your model here, and pass its text on as it comes
  });
});

const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => stop.abort());
await run({
  url: process.env.BOTCORE_URL ?? "",
  token: process.env.BOTCORE_TOKEN ?? "",
  runtimes: [echo],
  signal: stop.signal,
});
