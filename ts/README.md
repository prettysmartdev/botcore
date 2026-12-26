# @botcore/sdk

The SDK for TypeScript of [botcore](https://github.com/prettysmartdev/botcore), a persistent runtime for agents. botcore keeps conversation threads and the turns in them in a database, and sends each turn to a runner, which is your program with your agent in it. If a runner is stopped or killed, another one goes on with the turn.

The quickest start is `npx botcore init --lang ts`, with the [`@botcore/cli`](https://www.npmjs.com/package/@botcore/cli) package. The [quickstart](https://github.com/prettysmartdev/botcore/blob/main/docs/quickstart-typescript.md) goes from nothing to a first reply.

```ts
import { custom, run } from "@botcore/sdk/runtime";

const echo = custom("echo", { replay: true }, async (turn) => {
  await turn.step("reply", "pure", (step) => step.text(`You said: ${turn.input[0]?.text}`));
});

await run({ url: "http://127.0.0.1:8080", token: process.env.BOTCORE_TOKEN, runtimes: [echo] });
```

| Import | For |
|---|---|
| `@botcore/sdk/runtime` | A runner, and runtimes of your own |
| `@botcore/sdk/openresponses`, `/acp` | Runtimes for a model endpoint and for an ACP agent |
| `@botcore/sdk/client` | An app that submits input and follows threads |
| `@botcore/sdk/bff`, `/browser` | The same for browsers: the part on your backend, and the one in the page |
| `@botcore/sdk/runtimetest` | Tests of a runtime, without a botcore |
| `@botcore/sdk/testing` | Tests with a real botcore |

The SDK makes traces and metrics with OpenTelemetry, once your program sets providers for them. `@opentelemetry/api` is a peer dependency, so that both use one copy. [Traces and metrics](https://github.com/prettysmartdev/botcore/blob/main/docs/telemetry.md) says how.

It needs Node 22 or later. Only `/browser` is for browsers. The SDK and botcore have the same version numbers. It is an early version, and what it exports can still change.
