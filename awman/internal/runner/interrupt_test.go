package runner

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// startCrashable starts a thread whose first runner can crash. That one gives up
// soon on a command that it can't cancel, because after the crash it never can.
func startCrashable(t *testing.T) (*fixture, *process) {
	t.Helper()
	var p *process
	f := start(t, setup{o: Options{CancelWait: 30 * time.Millisecond}, api: func(_ *fixture, q *process) { p = q }})
	f.o.CancelWait = 5 * time.Second // for the runners after it
	return f, p
}

// crash ends the runner without a chance to tell awman anything.
func (f *fixture) crash(p *process) {
	f.t.Helper()
	p.die()
	f.Kill()
}

func TestAgentFails(t *testing.T) {
	const secret = "no login in /srv/awman/keys"
	for name, tc := range map[string]struct {
		code string
		kill bool
	}{
		"by itself":       {code: "agent_rate_limited"},
		"without sandbox": {code: "agent_turn_failed", kill: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{})
			f.secrets = []string{secret, "/srv/awman"}
			fail := make(chan struct{})
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
				run.Conversation("conversation-1")
				run.Message("never shown")
				if err := f.act(run, "one"); err != nil {
					return err
				}
				select {
				case <-fail:
				case <-ctx.Done():
				}
				return &daemontest.Failure{Code: "agent_rate_limited", Message: secret}
			})
			turn := f.Submit("one")
			f.untilDone("one")
			if tc.kill {
				if !f.d.KillSandbox(f.commandOf("one").ID) {
					t.Fatal("there was no sandbox to kill")
				}
			} else {
				close(fail)
			}
			f.failed(turn, "failed in awman ("+tc.code+")")
			if got, want := find[Stop](f, turn, EventStop), (Stop{Recovered: Fresh, Error: tc.code}); got != want {
				t.Errorf("stop is %+v, want %+v", got, want)
			}
			f.wantTypes(turn, EventStart, EventStop)
			f.wantNothingAlive()
			f.wantStarts("one", 1)

			f.acts("two")
			f.wantConversation(f.must("two"), Resumed)
			f.wantStarts("one", 1)
			f.want(t, "one", "two")
		})
	}
}

func TestPushFails(t *testing.T) {
	f := start(t, setup{})
	f.d.FailPush(&daemontest.Failure{Code: "push_failed", Message: "remote " + testRepo + " said no"})
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee42"); return nil })
	turn := f.fails("one", "(push_failed)")
	if s := find[Stop](f, turn, EventStop); s.Pushed || s.Error != "push_failed" {
		t.Errorf("stop is %+v", s)
	}
	if r, ok := f.Refs()[RefCommit]; ok {
		t.Errorf("a commit that is not on the remote is a ref: %q", r.Value)
	}
}

// awman 0.15.3 calls a command done that it finds after it was killed between
// the agent's end and the push. Its work is not on the branch, so the turn is
// not done, and the thread goes on.
func TestEndedWithoutPush(t *testing.T) {
	f := start(t, setup{})
	f.d.SkipPush(true)
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee42"); return nil })
	turn := f.fails("one", "without pushing its work")
	if s := find[Stop](f, turn, EventStop); s.Pushed || s.Error != "not_pushed" {
		t.Errorf("stop is %+v", s)
	}
	if r, ok := f.Refs()[RefCommit]; ok {
		t.Errorf("a commit that is not on the remote is a ref: %q", r.Value)
	}
	f.d.SkipPush(false)
	f.acts("two")
	f.must("two")
	f.wantStarts("one", 1)
}

func TestCancel(t *testing.T) {
	f := start(t, setup{})
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.wantNothingAlive()
	if c := f.commandOf("one"); c.Status != daemon.Cancelled || !c.CancelAsked {
		t.Errorf("the command is %+v", c)
	}
	f.acts("two")
	f.must("two")
	f.wantStarts("one", 1)
	f.want(t, "one/first", "two")
	f.wantSessions(1)
}

// Somebody else can cancel a command in awman, for example an operator.
func TestCancelledInAwman(t *testing.T) {
	f := start(t, setup{})
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	if err := f.d.Client().Cancel(t.Context(), f.commandOf("one").ID); err != nil {
		t.Fatal(err)
	}
	f.failed(turn, "cancelled in awman, and not by the runner")
	f.must("two")
	f.wantStarts("one", 1)
	f.want(t, "one/first")
}

// A runner that is told to stop, or that loses the thread while it lives, stops
// the command itself. The turn is not started again.
func TestRunnerGoes(t *testing.T) {
	for name, end := range map[string]func(*fixture){
		"stopped":          func(f *fixture) { f.Stop() },
		"lost the thread":  func(f *fixture) { f.Kill() },
		"while it can log": func(f *fixture) { f.until("text", func() bool { return len(f.Events()) > 2 }); f.Kill() },
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{})
			// It writes all the time, so that there is always something to store.
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
				if err := f.act(run, "one"); err != nil {
					return err
				}
				for tick := time.NewTicker(time.Millisecond); ; {
					select {
					case <-tick.C:
						run.Output("line")
						run.Activity(daemon.ActivityThinking, "more")
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			turn := f.Submit("one")
			f.untilDone("one")
			end(f)
			f.wantNothingAlive()
			if c := f.commandOf("one"); c.Status != daemon.Cancelled {
				t.Errorf("the command is %s", c.Status)
			}
			f.fresh()
			f.failed(turn, "lost its runner")
			f.acts("two")
			f.must("two")
			f.wantStarts("one", 1)
			f.want(t, "one", "two")
			f.wantSessions(1)
		})
	}
}

// After a crash the agent goes on alone. The next Open stops it, and waits for
// that, before the next command starts.
func TestRunnerCrashes(t *testing.T) {
	f, p := startCrashable(t)
	gone := make(chan struct{})
	var old *daemontest.Run
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		old = run
		defer close(gone)
		if err := f.act(run, "one"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	turn := f.Submit("one")
	f.untilDone("one")
	f.crash(p)
	if want := []string{f.commandOf("one").ID}; !slices.Equal(f.d.Alive(), want) {
		t.Fatalf("after the crash %v runs, want %v", f.d.Alive(), want)
	}
	f.fresh()
	f.failed(turn, "lost its runner")

	f.agent("two", func(_ context.Context, run *daemontest.Run) error {
		if !isClosed(gone) {
			t.Error("the new command started before the old agent was gone")
		}
		if alive := f.d.Alive(); !slices.Equal(alive, []string{run.Command}) {
			t.Errorf("%v runs beside the new command", alive)
		}
		return f.act(run, "two")
	})
	f.must("two")
	if err := f.act(old, "one"); err != daemontest.ErrGone {
		t.Errorf("the old agent can still act: %v", err)
	}
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the old command is %s", c.Status)
	}
	f.wantStarts("one", 1)
	f.want(t, "one", "two")
	f.wantSessions(1)
	if !strings.Contains(f.log.String(), "an earlier turn left behind") {
		t.Error("the runner didn't log that it stopped a command")
	}
}

// A command that was still queued when its runner crashed never starts.
func TestRunnerCrashesBeforeTheStart(t *testing.T) {
	f, p := startCrashable(t)
	f.must("zero")
	f.d.MaxJobs(0)
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	f.crash(p)
	f.fresh()
	f.failed(turn, "lost its runner")
	f.acts("two")
	next := f.Submit("two")
	f.until("the old command to be cancelled", func() bool { return f.commandOf("one").Status == daemon.Cancelled })
	f.d.MaxJobs(1)
	f.end(next, runtimetest.Done)
	f.wantStarts("one", 0)
	f.want(t, "two")
}

// A daemon that comes back in time ends the command as lost, and doesn't run it
// again. The sandbox goes on, and awman refuses the thread's profile until it
// is closed. The next turn's runner holds the thread, so it has awman close
// the profile, which stops the old sandbox, and the turn runs.
func TestDaemonRestarts(t *testing.T) {
	f := start(t, setup{})
	release := make(chan struct{})
	f.holds("one", release)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.WaitEvent(turn, EventStart)
	f.d.Kill()
	f.d.Restart()
	f.failed(turn, "(execution_lost)")
	if s := find[Stop](f, turn, EventStop); s.Error != "execution_lost" {
		t.Errorf("stop is %+v", s)
	}
	lost := f.commandOf("one")
	if lost.Attempt != 1 || !slices.Equal(f.d.Alive(), []string{lost.ID}) {
		t.Fatalf("alive: %v; the lost command: %+v", f.d.Alive(), lost)
	}

	f.agent("two", func(_ context.Context, run *daemontest.Run) error {
		if alive := f.d.Alive(); !slices.Equal(alive, []string{run.Command}) {
			t.Errorf("%v runs beside the new command", alive)
		}
		return f.act(run, "two")
	})
	f.must("two")
	close(release) // too late: the old sandbox was stopped
	f.wantNothingAlive()
	f.wantStarts("one", 1)
	f.wantStarts("two", 1)
	f.want(t, "one/first", "two")
}

// A command that was queued when the daemon died has done nothing, and awman
// starts it for the first time after the restart.
func TestDaemonRestartsWithAQueuedCommand(t *testing.T) {
	f := start(t, setup{})
	f.must("zero")
	f.acts("one")
	f.d.MaxJobs(0)
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	f.d.Kill()
	f.d.MaxJobs(1)
	f.d.Restart()
	f.end(turn, runtimetest.Done)
	if c := f.commandOf("one"); c.Attempt != 1 {
		t.Errorf("attempt %d", c.Attempt)
	}
	f.wantStarts("one", 1)
	f.want(t, "one")
}

func TestDaemonStaysAway(t *testing.T) {
	const wait = 200 * time.Millisecond
	f := start(t, setup{o: Options{DaemonWait: wait, CancelWait: 100 * time.Millisecond}})
	release := make(chan struct{})
	f.holds("one", release)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.WaitEvent(turn, EventStart)
	began := time.Now()
	f.d.Kill()
	f.failed(turn, "the awman daemon did not answer")
	if took := time.Since(began); took < wait || took > 5*time.Second {
		t.Errorf("the turn failed after %v, want a little more than %v", took, wait)
	}
	f.fails("while it is away", "the awman daemon did not answer")

	close(release)
	f.until("the old sandbox to go", func() bool { return len(f.d.Alive()) == 0 })
	f.d.Restart()
	f.acts("two")
	f.must("two")
	f.wantStarts("one", 1)
	f.wantStarts("while it is away", 0)
	f.want(t, "one/first", "one/second", "two")
}

// awman can start a command after its runner has given up on it. The next turn
// stops it first.
func TestDaemonReturnsWithWork(t *testing.T) {
	// Chase: the runner has given up cancelling the command by the time awman
	// is back, as it has after an hour, or after a crash of its own.
	f := start(t, setup{o: Options{DaemonWait: 50 * time.Millisecond, CancelWait: 50 * time.Millisecond, Chase: time.Nanosecond}})
	f.must("zero")
	f.holds("one", nil)
	f.d.MaxJobs(0)
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	f.d.Kill()
	f.failed(turn, "the awman daemon did not answer")
	f.d.MaxJobs(1)
	f.d.Restart()
	f.untilDone("one/first") // for the first time, with nobody following
	f.acts("two")
	f.must("two")
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command is %s", c.Status)
	}
	f.wantStarts("one", 1)
	f.want(t, "one/first", "two")
}

// The command arrived and the answer didn't. Nobody follows it, so the runner
// looks for it and cancels it.
func TestSubmitLosesItsAnswer(t *testing.T) {
	f := start(t, setup{api: func(f *fixture, p *process) {
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if c.Prompt != "one" {
				return next(ctx)
			}
			// Go's HTTP client can ask again by itself, and that has to fail too.
			f.d.LoseAnswers(100)
			defer f.d.LoseAnswers(0)
			return next(ctx)
		}
	}})
	f.holds("one", nil)
	turn := f.fails("one", "the awman daemon did not answer")
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command that nobody follows is %s", c.Status)
	}
	f.wantNothingAlive()
	f.wantTypes(turn)
	f.acts("two")
	f.must("two")
	if n := f.d.Starts("one"); n > 1 {
		t.Errorf("the prompt was started %d times", n)
	}
	f.wantNoRepeat(t)
}

// If the daemon dies between taking a command and starting its sandbox, awman
// runs it again by itself. The runner doesn't let it, once the agent has written
// something. TestSilentSecondAttempt has what happens before that.
func TestSecondAttempt(t *testing.T) {
	for name, tc := range map[string]struct {
		quick bool // the second attempt is done at once
	}{
		"running": {},
		"done":    {quick: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{})
			f.must("zero")
			f.holds("one", nil)
			if tc.quick {
				f.agent("one", func(_ context.Context, run *daemontest.Run) error { return f.act(run, "one/first") })
			}
			f.d.HoldLaunch(true)
			turn := f.Submit("one")
			f.WaitEvent(turn, EventStart)
			f.d.Kill()
			f.d.HoldLaunch(false)
			f.d.Restart()
			f.failed(turn, errRerun.Error())
			f.wantNothingAlive()
			c := f.commandOf("one")
			if c.Attempt != 2 {
				t.Fatalf("attempt %d, so this test shows nothing", c.Attempt)
			}
			if !tc.quick && c.Status != daemon.Cancelled {
				t.Errorf("the command is %s", c.Status)
			}
			if c.Starts > 1 {
				t.Errorf("the prompt was started %d times", c.Starts)
			}
			f.acts("two")
			f.must("two")
			f.wantNoRepeat(t)
		})
	}
}

// awman can fail to stop a sandbox. The runner says so and doesn't pretend.
func TestSandboxLeftBehind(t *testing.T) {
	f := start(t, setup{})
	release := make(chan struct{})
	f.d.LeaveSandbox(true)
	f.agent("one", func(_ context.Context, run *daemontest.Run) error {
		if err := f.act(run, "one"); err != nil {
			return err
		}
		<-release
		return nil
	})
	turn := f.Submit("one")
	f.untilDone("one")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	if len(f.d.Alive()) != 1 {
		t.Fatal("the sandbox is gone, so this test shows nothing")
	}
	if log := f.log.String(); !strings.Contains(log, "level=WARN") || !strings.Contains(log, "did not confirm that its sandbox is gone") {
		t.Errorf("there is no warning in the log:\n%s", log)
	}
	// awman keeps a second agent out of the clone until then, and can't
	// close the profile either.
	f.fails("two", "settings_profile_busy")
	f.wantStarts("two", 0)
	close(release)
	f.until("the sandbox to go", func() bool { return len(f.d.Alive()) == 0 })
	f.wantStarts("one", 1)
	f.want(t, "one")
}

func TestSlowCancel(t *testing.T) {
	f := start(t, setup{o: Options{CancelWait: 50 * time.Millisecond}, api: func(f *fixture, p *process) {
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if alive := f.d.Alive(); len(alive) > 0 {
				t.Errorf("%q was submitted while %v ran", c.Prompt, alive)
			}
			return next(ctx)
		}
	}})
	f.d.SlowCancel(time.Second)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	if len(f.d.Alive()) != 1 {
		t.Error("the turn's end waited for the sandbox, longer than CancelWait")
	}
	if !strings.Contains(f.log.String(), "its sandbox may still run") {
		t.Error("the runner didn't log that the sandbox may still run")
	}
	f.acts("two") // fails if the old sandbox still runs
	f.must("two")
	f.wantStarts("one", 1)
	f.want(t, "one/first", "two")
}

// If something can't be stored, the agent must not work on without a record.
func TestStoringFails(t *testing.T) {
	for name, u := range map[string]*unstorable{
		"the start":     {key: "awman/start", after: true},
		"what it wrote": {key: "awman/1"},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{wrap: func(r *Runtime) runtime.Runtime { u.Runtime = r; return u }})
			f.holds("one", nil)
			f.fails("one", errStore.Error())
			f.wantNothingAlive()
			if c := f.commandOf("one"); c.Status != daemon.Cancelled {
				t.Errorf("the command is %s", c.Status)
			}
			f.acts("two")
			f.must("two")
			if n := f.d.Starts("one"); n > 1 {
				t.Errorf("the prompt was started %d times", n)
			}
			f.wantNoRepeat(t)
		})
	}
}

// If only the end can't be stored, the work was done all the same, and is not
// done again.
func TestStoringTheEndFails(t *testing.T) {
	u := &unstorable{key: "awman/end"}
	f := start(t, setup{wrap: func(r *Runtime) runtime.Runtime { u.Runtime = r; return u }})
	f.acts("one")
	f.fails("one", errStore.Error())
	f.acts("two")
	f.must("two")
	f.wantStarts("one", 1)
	f.want(t, "one", "two")
}

// awman gives an agent time to stop before it kills the sandbox. A runner that
// still holds the thread, because a client cancelled the turn, waits for that,
// longer than it could if it had lost the thread.
func TestCancelWaitsForASlowStop(t *testing.T) {
	f := start(t, setup{o: Options{CancelWait: 20 * time.Millisecond, StopWait: 5 * time.Second}})
	f.d.SlowCancel(300 * time.Millisecond)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.wantNothingAlive()
	if strings.Contains(f.log.String(), "its sandbox may still run") {
		t.Error("the runner gave up on the sandbox")
	}
}

// A command that awman had not started when it went away is still its to
// start when it is back, after the turn has failed. The runner goes on
// cancelling it, so that it never starts.
func TestQueuedCommandIsCancelledOnceAwmanIsBack(t *testing.T) {
	f := start(t, setup{o: Options{DaemonWait: 50 * time.Millisecond, CancelWait: 50 * time.Millisecond}})
	f.d.HoldLaunch(true)
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	f.d.Kill()
	f.failed(turn, "the awman daemon did not answer")
	f.d.Restart()
	f.until("the command to be cancelled", func() bool { return f.commandOf("one").Status == daemon.Cancelled })
	f.d.HoldLaunch(false)
	f.wantStarts("one", 0)
	f.wantNothingAlive()
	f.until("the runner to log that it cancelled the command", func() bool {
		return strings.Contains(f.log.String(), "after awman came back")
	})
}

// The conversation of a first turn that was cut off is in no ref. awman has
// it once the command has ended, and the thread's next owner takes it from
// there.
func TestConversationOfAnInterruptedFirstTurn(t *testing.T) {
	f, p := startCrashable(t)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	// What a starting runner does: it stops what the dead one left.
	if n, err := Clean(t.Context(), f.d.Client(), f.o); err != nil || n != 1 {
		t.Fatalf("Clean = %d, %v", n, err)
	}
	f.fresh()
	f.failed(turn, "lost its runner")
	f.acts("two")
	f.wantConversation(f.must("two"), Resumed)
}

// Two turns in a row can be cut off. The conversation is then that of the
// newest command that has one, and not lost because the newest has none.
func TestConversationBehindACommandWithoutOne(t *testing.T) {
	f, p := startCrashable(t)
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	if n, err := Clean(t.Context(), f.d.Client(), f.o); err != nil || n != 1 {
		t.Fatalf("Clean = %d, %v", n, err)
	}
	// The second runner crashes as well, and awman loses the run with its
	// result.
	second := newProcess(f.d.Client())
	f.StartRunner(New(f.cfg, second, f.o))
	f.failed(turn, "lost its runner")
	f.holds("two", nil)
	turn = f.Submit("two")
	f.untilDone("two/first")
	f.crash(second)
	f.d.Kill()
	f.d.Restart()
	if c := f.commandOf("two"); c.Code != "execution_lost" || c.Resume == "" {
		t.Fatalf("the command ended as %+v, so this test shows nothing", c)
	}
	f.fresh()
	f.failed(turn, "lost its runner")
	f.acts("three")
	// The lost run left the profile busy, so the turn has two commands.
	if got := find[Stop](f, f.must("three"), EventStop); got.Recovered != Resumed || got.Error != "" {
		t.Errorf("the turn stops as %+v, want the conversation of the first turn and no error", got)
	}
	if c := f.d.Commands(); c[len(c)-1].Resume != f.commandOf("two").Resume {
		t.Errorf("the last command goes on in %q, want the first turn's conversation", c[len(c)-1].Resume)
	}
}

// awman restarts in a few seconds. A turn that comes meanwhile waits for it,
// both when its thread is to be opened and when it is held.
func TestTurnWaitsForAShortRestart(t *testing.T) {
	for name, held := range map[string]bool{"open": false, "held": true} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{o: Options{DaemonWait: 5 * time.Second}})
			if held {
				f.must("zero")
			}
			f.d.Kill()
			f.acts("one")
			turn := f.Submit("one")
			time.Sleep(100 * time.Millisecond)
			f.d.Restart()
			f.end(turn, runtimetest.Done)
			f.wantStarts("one", 1)
		})
	}
}
