# Kill tests for the awman runner

These tests run botcore, a runner and an awman daemon as processes, kill them with
SIGKILL while an agent works, start them again, and check what the outside world
saw. The in-process counterpart is in `awman/internal/runner`.

`make chaos-demo` is the short version to watch: one job beside a plain retry loop, with the
stand-ins here or with the real awman. [docs/chaos-demo.md](../../docs/chaos-demo.md) has it.

## What is real

| Part | Here |
|---|---|
| botcore | The real server binary, built from `server/cmd/botcore`, on SQLite, with a lease of 3 or 4 seconds |
| Runner | The real packages, put together by `cmd/runner` as `cmd/botcore-awman` does. Only the times differ, because the product has no settings for them. awman's lease is less than a second long, and `internal/times` has its rule |
| awman | **A stand-in**: `cmd/fakeawman` serves `internal/daemon/daemontest` on a Unix socket. In the snapshot tests, the test's own process does |
| Sandbox | **A stand-in**: `cmd/fakeagent` in a process group of its own, which follows the script in its prompt. Parallel calls are processes of their own in that group. It takes 150 ms to stop one that is cancelled, or longer where a test says so. One whose lease has ended is killed at once |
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
| `TestHungRunnerLosesItsSandbox` | The runner hangs (SIGSTOP) for longer than the lease. awman ends its agent before a runner on another machine starts one, and the first runner changes nothing when it wakes up. With a journal, the other machine ends the turn |
| `TestKillPlainTurnAtAPoint` | awman, or everything at once, dies at a chosen point, also between the agent's end and the push. The turn fails with the reason, unless its end was stored |
| `TestCancelDuringParallelCalls` | A client cancels, and the agent is dead when the turn has ended |
| `TestNextRunner` | A new runner process takes over from a dead one, and the old agent is dead before any command starts |
| `TestRunnerCleansUp` | The same if the thread gets no other turn. The old agent is dead when the new runner connects |
| `TestRunnerStopsWhatRuns` | The runner is told to stop and awman takes longer to stop an agent than a turn waits. The turn gives its lease up, awman kills the agent, and the runner's process ends only then |
| `TestRunnerLetsATurnEnd` | The same with `finish_timeout`: the running turn ends well, and the next one waits for the next runner |
| `TestRunnerStopsAfterFinishTimeout` | The turn takes longer than that, and is stopped |
| `TestSecondRunnerIsRefused` | A second runner beside the same daemon ends with an error and stops nothing |

## Snapshots

A turn that did not end well leaves its files in a snapshot of awman's, whose id is in the thread's
ref `awman.snapshot`. The tests in `snapshot_test.go` hold the runner to what that promises. For them, the
stand-in for awman runs in the test's process, so that the test can look into its store at any moment. Its
machines share one store. The runner and the agents are processes as before.

Each runner talks to awman and to botcore through a gate (`gate_test.go`), an HTTP proxy that knows the
requests by name. A test can kill the runner exactly when one arrives, before anybody has read it, or when
it is answered, before the runner hears of it. After each request that can change a ref or a snapshot,
the test compares the two:

- The ref names a snapshot that awman has stored for the thread, or nothing.
- A new session starts from the ref's snapshot, or from the branch if there is none, and its first agent
  finds exactly those files.
- After a turn that ended well, the ref is empty, and awman has nothing stored if the runner lived.
- After any other turn whose runner lived, the ref leads to the files as the turn left them. For a cancelled
  turn, that is so once the runner has given the thread up or the next turn has started.
- A turn that ended well without a push, in a clone from a snapshot, counts as such a turn.
- No id of a snapshot is in the log.

| Test | What happens |
|---|---|
| `TestKillAroundSnapshot` | The runner dies on either side of each write around a snapshot, and the thread goes on beside the same awman or on another machine |
| `TestKillAroundCloneFromSnapshot` | It dies as it asks for a clone from the snapshot |
| `TestMoveWithSnapshot` | The machine or the session is gone after a turn that ended in one of seven ways |
| `TestMoveBack` | The thread returns to a machine that has an older session of it |
| `TestLostSnapshot` | The snapshot is gone, so the turn fails and no agent starts |
| `TestSnapshotNotStored` | awman can't store one, is too late, or dies while it is pending |
| `TestKillEverythingDuringASnapshot` | awman, or everything at once, dies while one is pending |
| `TestLostSnapshotAnswer` | awman does its work and its answer gets lost |
| `TestLateRequestOfOldOwner` | A request reaches awman after another runner took the thread over |
| `TestKillWhileDeleting` | The runner dies as it removes the snapshots of a deleted thread |
| `TestCancelWhileSnapshotIsTaken`, `TestCancelBeforeGoodEndIsStored`, `TestSessionClosedAfterCancel`, `TestCancelledFirstTurnAfterMove` | Nobody dies, and a cancel or a closed session comes between a turn and the store of where its files are |
| `TestUnsavedFilesAfterAMove` | awman can't store a failed turn's files, and the machine is lost: the next turn says so once |
| `TestReleasedSnapshotIsNamedAgain` | A turn fails without a change after its session's snapshot was removed |
| `TestSnapshotsRandomly` | Five turns that end in different ways, with random kills and moves |

`TestReleasedSnapshotIsNamedAgain` checks that awman never names a snapshot again that it has removed: a
session without changes gets a new one. The stand-in also refuses a push to a branch that has moved on. A clone from a
snapshot that the branch already holds starts from the branch, and the two are merged only if someone else
pushed, as awman does.

## The journal

In `journal_test.go`, the runner serves its journal and `cmd/fakeagent` plays aw with `internal/journal/fakeaw`.
The model is a script, and tells the ledger each conversation that it gets. The turns run
again, so a prompt may be started more than once here. The stand-in reads the clone's real files for each snapshot.
Checked, besides the above:

- No outside action arrives twice. For each call of a finished turn, the model was told that it was done, and it
  was, or that nobody knows.
- With each stored call, the ref names a stored snapshot that has the call's file. An agent on another machine
  starts with exactly the files of the ref's snapshot.
- The next turn's conversation begins with all of the last one, and its clone has each file that the model
  believes to have written.
- After a turn that ended well, awman has no snapshot of the thread, and during a turn at most three.
- No token of an agent is in the log.

| Test | What happens |
|---|---|
| `TestKillAroundAStoredCall` | The runner, the sandbox, botcore, awman, all of them at once or a whole machine dies after an output was taken and before its files are safe, after that and before the step is stored, and after the step |
| `TestJournaledTurnAndItsStore` | The store of the snapshots is slow, or refuses one and comes back |
| `TestSnapshotsDontGrowWithCalls` | A turn with many calls |
| `TestKillJournaledTurnAtAPoint` | The same victims at six points from the clone to the stored end. The turn is always done |
| `TestJournaledTurnOutlastsBotcore` | botcore is away for longer than the lease. The runner stops its agent, and the turn goes on afterwards |
| `TestKillJournaledTurn` | One or two of them die at random moments. The turn is always done |

## How to run them

```sh
cd awman
go test -race -count=1 ./killtest                                             # a few minutes
BOTCORE_AWMAN_KILL_ROUNDS=200 go test -race -count=1 -timeout 1h ./killtest   # longer
```

`BOTCORE_AWMAN_KILL_ROUNDS` is how often each of the four random tests runs, 8 by default.
Each round logs its seed. To run one again:

```sh
BOTCORE_AWMAN_KILL_SEED=560436303 go test -race -count=1 -v -run TestKillTwice ./killtest
```

A seed gives the same victims, scripts and waits. The processes don't run at the same speed
again, so a rare failure can take several tries.

The tests need `go` and the module in `server/`, and Linux or macOS. Without `server/` they skip.

## What they do not show

- Anything about a real awman daemon or a real container. The stand-in behaves as we read awman 0.16 to
  behave, and a process group is much easier to kill than a container.
- Much about an awman daemon that dies. Some tests restart the stand-in inside of their own
  process, which is a model of awman's rules and kills no process. More of that is in the tests of
  `awman/internal/runner`.
- Real files in a real snapshot. The stand-in's snapshot is one text with the names and contents of a
  clone's files, and a pushed branch is another. It knows no Git history, so a push that would be refused is not.
- An awman daemon that dies and stays away. Nobody ends its sandboxes until it is back, and if the
  thread moves to another machine meanwhile, both agents work.
- The real length of awman's lease, and how long a real awman takes to end a sandbox.
- A machine that loses power, or a full disk.
- Postgres, or more than one instance of botcore. `example/` has those, with another runtime.
- That a turn without a journal survives. If its runner or its sandbox died, it fails, on purpose.
- The real aw. `TestRealAw` in `awman/internal/runner` has that, beside the stand-in for awman.
