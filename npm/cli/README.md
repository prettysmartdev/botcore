# @botcore/cli

The [botcore](https://github.com/prettysmartdev/botcore) binary for a project's own scripts.

```sh
npm install --save-dev @botcore/cli
npx botcore dev
```

`botcore dev` runs botcore on this machine, on a SQLite file in the project. Runners and clients use [`@botcore/sdk`](https://www.npmjs.com/package/@botcore/sdk). The [quickstart](https://github.com/prettysmartdev/botcore/blob/main/docs/quickstart-typescript.md) goes from nothing to a first reply.

What the package does:

- It is a small launcher in JavaScript, without dependencies. The version of the package is the version of botcore.
- When it is installed, it fetches the binary for this machine from the GitHub release of that version. If install scripts are turned off, or that failed, `npx botcore` does it the first time.
- It checks the SHA-256 of what it fetched against `checksums.json`, which is part of this package. Anything else is thrown away and never run, and fails the install. No other code comes from the network.
- There are binaries for Linux, macOS and Windows, each on x64 and arm64.

A program that starts botcore itself gets the path of the binary from `lib/path.js`, which prints it, and fetches and checks the binary first if it isn't there:

```sh
node node_modules/@botcore/cli/lib/path.js
```

Behind a proxy, set `HTTPS_PROXY`. That needs Node 22.21 or later, or 24.5 or later.
