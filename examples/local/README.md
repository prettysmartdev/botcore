# Local agents: Claude Code, Codex and aw

Three real agents on botcore, each with a real model, on your own machine. Claude Code and Codex run behind their adapters for the Agent Client Protocol, with the runtime [`sdk/acp`](../../sdk/acp). [aw](https://github.com/prettysmartdev/aw) runs as `aw -s`, with a small runtime of its own in [`aw.go`](aw.go).

> **The agents run on your machine, with your rights, and in no sandbox.** They can read and write files and run commands as you. The runner sets each one up to ask before it changes a file, and that question is the main guard. Read it before you answer, and don't use this on a machine with data that you can't afford to lose or leak.

What each one does without a question:

- **Claude Code** starts in its mode "Manual". It reads files, and does what the allow rules of your own settings in `~/.claude` let it do.
- **Codex** starts in its mode "Read-only". It runs commands in its own sandbox, which can read your files but not change them or use the network.
- **aw** asks about every tool call.

You can choose another mode, see [Modes](#modes). An agent that then doesn't ask about every change still runs, and the runner warns about it at its start.

## Run it

In the root of a clone of botcore:

```sh
make botcore
bin/botcore dev --run examples/local
```

The first command builds botcore. The second one starts it, and beside it the runner of this directory: it installs the adapters, which take about 1 GB, and fetches aw's components the first time, and then says which agents can run and what the others miss. An agent that misses something is left out, and the others run. `Ctrl-C`, or `q` in the view, stops botcore and the runner. The next start takes a few seconds and has the threads of the last one.

Talk to an agent in the view: `N` begins a thread with the runtime that you choose, `i` sends the next message, and `a` answers a question. Or from a second terminal, in the same directory:

```sh
bin/botcore dev send --runtime claude "What is in this directory?"    # or codex, or aw
```

It prints the thread's id and the reply, and the command that goes on with that thread: `bin/botcore dev send --thread ID "..."`. When the agent asks whether it may do something, it shows the choices and takes your answer.

## What you need

| For | You need |
|---|---|
| All | Go 1.27 or newer, and make. Linux or macOS |
| Claude Code and Codex | Node 22 or newer, with npm |
| Claude Code | A login: install [Claude Code](https://claude.com/claude-code), run `claude`, and then `/login` |
| Codex | A login: `npx codex login` in this directory, after the first start. Or with a key: `printenv OPENAI_API_KEY \| npx codex login --with-api-key` |
| aw | aw 0.3.0 or newer on the `PATH`, and a key for the Anthropic API in `AW_ANTHROPIC_API_KEY` |

`make check` in this directory says what is missing without starting anything. It can see that a program or a key is missing. It can only guess whether a login is there: if a turn fails for the lack of one, the thread says so.

aw's key has a name of its own on purpose. Claude Code uses `ANTHROPIC_API_KEY` if it finds one, and bills that key in place of your login. So leave `ANTHROPIC_API_KEY` unset, unless that is what you want.

## A new thread

Each `botcore dev send` without `--thread` begins a new thread, and so does `N` in the view. Each thread has a directory of its own in `work/` here, which is where its agent works.

To start from nothing, stop botcore and remove `.botcore/` in the directory that you started it in, and `work/` here.

## Modes

The modes are those of [awman](https://github.com/prettysmartdev/awman). `AGENT_MODE` sets one for all three agents, and `CLAUDE_MODE`, `CODEX_MODE` and `AW_MODE` for one of them:

```sh
AGENT_MODE=auto AW_MODE=ask bin/botcore dev --run examples/local
```

| | Claude Code | Codex | aw |
|---|---|---|---|
| `ask`, the start | "Manual" (`default`) | "Read-only" (`read-only`) | asks about every tool call |
| `plan` | `plan` | `read-only`, the same as `ask` | none |
| `auto` | `auto`: a model decides | `workspace-write`: changes files in the thread's directory | none |
| `yolo` | `bypassPermissions` | `agent-full-access` | `--approval allow-all` |

- A variable wins over the agent's own settings. An agent never runs in another mode than the one that was asked for: if it doesn't have that mode, it is off in the list of the start, which says why, and the others run.
- Without a variable, Claude Code keeps the mode that `permissions.defaultMode` names in your own `~/.claude/settings.json`, and Codex takes the adapter's `INITIAL_AGENT_MODE`.
- Claude Code has no `yolo` for root, or where `permissions.disableBypassPermissionsMode` in your settings turns it off. It is off then.
- With a variable, each session of Claude Code is set to the mode when it is opened, so it also reaches the threads that are there. If the adapter doesn't take the mode, the turn fails and says so. aw gets its flag on every turn.
- For each agent that doesn't ask about every change, the start has one line that says what it does, where that was set and how to change it:

  ```
  WARNING claude runs in "auto": a model decides what it changes and runs, and you are not asked. Set by AGENT_MODE. Start with CLAUDE_MODE=ask to be asked
  ```

- Without a variable, a thread of Claude Code that is there goes on in the mode that it had last. Codex's mode is for new threads.
- The warning is about the mode only. Allow rules in Claude Code's settings, and Codex's own `config.toml`, can let more through without a question, and the runner doesn't read them.

## With a botcore of your own

The runner is also a command by itself, for the botcore that `BOTCORE_URL` and `BOTCORE_TOKEN` name:

```sh
make botcore/run            # sets up what is not set up yet, and starts the runner
go run . runner             # only the runner
```

`botcore dev send` and `botcore tui` talk to that botcore with the same two variables.

The agents are not given the `BOTCORE_*` variables. That keeps a token of your own botcore from them. The token of `botcore dev` is the same everywhere and no secret.

## What is here

| File | Holds |
|---|---|
| `Makefile` | The target `botcore/run`, which `botcore dev --run` makes: the set-up, and then the runner |
| `main.go` | The runner |
| `agents.go` | What each agent needs, and how the runner starts it |
| `modes.go` | The mode that each agent starts in, and the warning about one that does not ask |
| `aw.go`, `aw.toml`, `aw.lock` | The runtime for aw, its agent, and the checksums of its components |
| `package.json`, `package-lock.json` | The adapters and their exact versions |
| `main_test.go` | Tests with stand-ins for the agents. They call no model |

aw's runtime here has no journal. So a turn of aw that loses its runner fails, and the next turn goes on with the conversation.
