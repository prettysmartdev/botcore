# Quickstart: TypeScript

From nothing to a first reply from an agent of your own. You need Node 22.18 or later, which runs TypeScript as it is.

> Nothing is released yet, so the packages `@botcore/cli` and `@botcore/sdk` aren't on npm. The commands that install them work from the first release on. Until then, see [Before the first release](#before-the-first-release).

## 1. Start a project

```sh
mkdir my-agent && cd my-agent
npm init -y
npm install @botcore/sdk
npm install --save-dev @botcore/cli
npx botcore init --lang ts
```

[`@botcore/cli`](../npm/cli/README.md) has the `botcore` binary for your machine. It fetches it from the release and checks it against the checksum in the package. The npm package that is called just `botcore` is not ours.

`botcore init` writes a small starter into the directory `starter/`: a runner, which has the agent, and a client, which talks to it. It also adds scripts to `package.json`.

## 2. Run it

Use three terminals, all in the directory `my-agent`. The first one runs botcore:

```sh
npx botcore dev
```

It keeps its data in `.botcore/` in your project, and needs no database and no set-up. It says where it listens and with which token, and writes both to `.botcore/dev.env`, where the starter finds them. Then it shows the threads in the terminal, with the log below them: `enter` opens one, `?` shows the keys, and `q` stops botcore.

The second one runs the agent:

```sh
npm run starter:runner
```

And the third one talks to it:

```sh
npm run starter:client -- "Hello"
```

```
You said: Hello
{"status":"done"}
```

Stop the runner, send another message, and start the runner again: the message waited for it. If you stop a runner in the middle of a reply, the next one goes on with it at once. If it is killed, the next one waits until botcore is sure that it is gone, for up to 30 seconds.

## 3. Make it yours

The agent is `echo` in `starter/runner.mts`. It repeats what it is told. Call your model there, and pass its text on with `step.text`. Each model or tool call is a step of its own, so that a turn which is run again doesn't repeat what is done.

If you have an agent already, `@botcore/sdk/openresponses` and `@botcore/sdk/acp` run a model endpoint or an ACP agent without code of your own. For a web app, `@botcore/sdk/bff` and `@botcore/sdk/browser` bring the replies to the browser.

## 4. Test it

`@botcore/sdk/testing` gives a test a real botcore, on a database that is gone after it. It starts the binary of `@botcore/cli`:

```ts
import { after, test } from "node:test";

import { Client } from "@botcore/sdk/client";
import { startBotcore } from "@botcore/sdk/testing";

const botcore = await startBotcore();
after(() => botcore.stop());

test("the agent", async () => {
  const client = new Client({ url: botcore.url, token: botcore.token });
  // Start your runner with the same URL and token, create a thread, submit a turn and read its events.
});
```

The option `env` has settings of botcore by the names of their variables. The turn of a runner that is killed goes on once its lease has run out, which takes 30 seconds. A test that kills runners sets a shorter one: `startBotcore({ env: { BOTCORE_LEASE_TTL: "4s" } })`.

If a test ends without `stop`, or is killed, its botcore stops too.

## 5. Watch it

Each turn is one trace of OpenTelemetry, from the submit to the last step. [Traces and metrics](telemetry.md) says how to turn that on.

## If something is wrong

- `npx botcore doctor` checks the database, the port and the connection, and says what to change.
- `npx botcore dev --reset` starts again with an empty database.
- `npx botcore dev --no-tui` prints the log instead of showing the threads.
- `npx botcore dev --help` has the rest.
- pnpm and some other package managers don't run install scripts. Then the first `npx botcore` fetches the binary.

## Before the first release

In a clone of this repository, build both packages and the binaries they need. That takes Go 1.26:

```sh
make dist npm-packages VERSION=v0.0.0-local.1
```

In your project, install the two files instead of the names. The variable says where the binary is, in place of a release on GitHub, and only this one command needs it:

```sh
npm install /path/to/botcore/dist/npm/botcore-sdk-0.0.0-local.1.tgz
BOTCORE_TEST_CLI_RELEASE=/path/to/botcore/dist/release \
  npm install --save-dev /path/to/botcore/dist/npm/botcore-cli-0.0.0-local.1.tgz
```

The checksums are in the package here too, so build both again together: a binary from another build is refused.
