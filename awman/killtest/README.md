# Kill tests for the awman runner

These tests run botcore, a runner and an awman daemon as processes, kill them with
SIGKILL while an agent works, start them again, and check what the outside world
saw. The in-process counterpart is in `awman/internal/runner`.

## What is real

| Part | Here |
|---|---|
| botcore | The real server binary, built from `server/cmd/botcore`, on SQLite, with a lease of 2 or 3 seconds |
| Runner | The real packages, put together by `cmd/runner` as `cmd/botcore-awman` does. Only the times differ, because the product has no settings for them |
| awman | **A stand-in**: `cmd/fakeawman` serves `internal/daemon/daemontest` on a Unix socket |
| Sandbox | **A stand-in**: `cmd/fakeagent` in a process group of its own, which follows the script in its prompt. Parallel calls are processes of their own in that group. It takes 150 ms to stop one that is cancelled |
| The outside world | A ledger inside the test process. It writes down every action that arrives before it answers, and no other process can read or change it |
| The network | Real, over loopback. The tests that cut it put a small TCP proxy between the runner and botcore |

## What is checked

Every test ends with one more turn on the thread, unless it says otherwise, and with these checks:

- No action arrived twice, and no prompt was started twice.
- Two agents of one thread were never alive at the same time. The ledger looks when one starts.
- Every turn ended exactly once. One that is done did everything in its script, and what an
  interrupted one did is the beginning of its script.
- The thread's next turn is done. If the runner was killed, it waits until the old agent is
  gone; after any other kill, the old agent is gone before the old turn ends.
- No agent is alive.
- Nothing in the thread's log has the repository's address, a path, a socket, an id of awman or botcore's address.

| Test | What happens |
|---|---|
| `TestKillAtPoint` | The runner, the sandbox or botcore dies at a chosen point |
| `TestKillRandomly` | One of them dies at a random moment |
| `TestKillTwice` | Two kills, or a cancel and a kill, with or without a second turn waiting |
| `TestCutNetwork` | The runner is cut off for longer than the lease, and has to stop its agent before botcore gives the thread to a runner on another machine |
| `TestCancelDuringParallelCalls` | A client cancels, and the agent is dead when the turn has ended |
| `TestNextRunner` | A new runner process takes over from a dead one, and the old agent is dead before any command starts |
| `TestRunnerCleansUp` | The same if the thread gets no other turn. The old agent is dead when the new runner connects |
| `TestSecondRunnerIsRefused` | A second runner beside the same daemon ends with an error and stops nothing |

## How to run them

```sh
cd awman
go test -race -count=1 ./killtest                                             # under a minute
BOTCORE_AWMAN_KILL_ROUNDS=200 go test -race -count=1 -timeout 1h ./killtest   # longer
```

`BOTCORE_AWMAN_KILL_ROUNDS` is how often each of the two random tests runs, 8 by default.
Each round logs its seed. To run one again:

```sh
BOTCORE_AWMAN_KILL_SEED=560436303 go test -race -count=1 -v -run TestKillTwice ./killtest
```

A seed gives the same victims, scripts and waits. The processes don't run at the same speed
again, so a rare failure can take several tries.

The tests need `go` and the module in `server/`, and Linux or macOS. Without `server/` they skip.

## What they do not show

- Anything about a real awman daemon or a real container. The stand-in behaves as we read awman 0.15 to
  behave, and a process group is much easier to kill than a container.
- What happens when the awman daemon dies. Nothing here kills it. Its rules after a restart are
  only modelled in the process of the tests in `awman/internal/runner`.
- That an agent stops soon after its runner dies. It goes on until a runner starts beside the
  same daemon. If the thread moves to another machine meanwhile, both agents work.
- A runner that is frozen instead of dead, a machine that loses power, or a full disk.
- Postgres, or more than one instance of botcore. `example/` has those, with another runtime.
- That a turn survives. A turn whose runner or sandbox died fails, on purpose.
