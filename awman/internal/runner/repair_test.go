package runner

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// startUnanswered starts a thread whose first runner gets no answer to the
// command "one". took does what awman does with the request, if anything.
func startUnanswered(t *testing.T, took func(*fixture, func() error), unfinished func(*fixture)) *fixture {
	return start(t, setup{o: Options{CancelWait: 400 * time.Millisecond}, api: func(f *fixture, p *process) {
		var lost atomic.Bool
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if c.Prompt != "one" {
				return next(ctx)
			}
			took(f, func() error { _, err := next(ctx); return err })
			lost.Store(true)
			return daemon.Command{}, errors.New("the connection broke")
		}
		p.unfinished = func(next func() ([]daemon.Command, error)) ([]daemon.Command, error) {
			if lost.CompareAndSwap(true, false) {
				if out, err := next(); err != nil {
					unfinished(f)
					return out, err
				}
				unfinished(f)
			}
			return next()
		}
	}})
}

// Session of the SDK says that a session has to notice and repair at the next
// turn what it needs. The runner holds the thread for minutes between turns.
func TestSessionClosedBetweenTurns(t *testing.T) {
	f := start(t, setup{})
	f.must("one")
	if err := f.d.Client().CloseSession(t.Context(), f.wantSessions(1)[0].ID); err != nil {
		t.Fatal(err)
	}
	f.Wait(f.Submit("two")) // may fail
	f.must("three")
}

// config.Stop says that the turn after an interrupted one goes on in the same
// conversation. awman gives its id with the result of the cancelled command.
func TestConversationAfterAnInterruption(t *testing.T) {
	for _, how := range []string{"cancel", "crash"} {
		t.Run(how, func(t *testing.T) {
			var f *fixture
			var p *process
			if how == "crash" {
				f, p = startCrashable(t)
			} else {
				f = start(t, setup{})
			}
			f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
				run.Conversation("conversation-1")
				if err := f.act(run, "one"); err != nil {
					return err
				}
				<-ctx.Done()
				return ctx.Err()
			})
			turn := f.Submit("one")
			f.untilDone("one")
			if how == "cancel" {
				f.Cancel(turn)
				f.end(turn, runtimetest.Cancelled)
				f.until("the agent to go", func() bool { return len(f.d.Alive()) == 0 })
			} else {
				f.crash(p)
				f.fresh()
			}
			f.must("two")
			if c := f.commandOf("two"); c.Resume != "conversation-1" {
				t.Errorf("the next turn resumes %q", c.Resume)
			}
		})
	}
}

func TestConversationIsGone(t *testing.T) {
	refs := map[string]string{}
	f := start(t, setup{refs: refs, api: func(_ *fixture, p *process) {
		s, err := p.CreateSession(t.Context(), "key", daemon.NewSession{
			Repo: testRepo, Branch: "botcore/thread-1", Push: true, Labels: map[string]string{LabelThread: "thread-1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		refs[RefConversation] = s.ID + " conversation-0"
	}})
	// awman started nothing, so the prompt goes in once more, to a new
	// conversation.
	turn := f.must("one")
	f.wantStarts("one", 1)
	f.wantRestarted(turn)
	f.must("two")
}

// wantRestarted fails unless the turn has two commands: one that was to go on
// in the conversation, and one that started a new one and stopped.
func (f *fixture) wantRestarted(turn core.TurnID) {
	f.t.Helper()
	var starts []string
	for _, e := range f.Events() {
		if e.Turn == turn && e.Type == EventStart {
			var v Start
			if err := json.Unmarshal(e.Data, &v); err != nil {
				f.t.Fatal(err)
			}
			starts = append(starts, v.Conversation)
		}
	}
	if !slices.Equal(starts, []string{Resumed, Fresh}) {
		f.t.Errorf("%s has the starts %v, want a resumed one and then a fresh one", turn, starts)
	}
	if got := find[Stop](f, turn, EventStop); got.Recovered != Fresh || got.Error != "" {
		f.t.Errorf("%s stops as %+v, want a fresh conversation and no error", turn, got)
	}
}

// awman can refuse to go on in a conversation that it has, for example after
// a run that it lost, or because the agent's login was renewed. Nothing was started, so the turn gets a new conversation
// and the thread goes on, instead of failing for good.
func TestResumeIsRefused(t *testing.T) {
	for _, code := range []string{"native_capability_unavailable", "credentials_changed"} {
		t.Run(code, func(t *testing.T) { resumeIsRefused(t, code) })
	}
}

func resumeIsRefused(t *testing.T, code string) {
	f := start(t, setup{})
	f.must("one")
	f.d.RefuseResume(code)
	turn := f.must("two")
	f.wantStarts("two", 1)
	f.wantRestarted(turn)
	var refused, ran int
	for _, c := range f.d.Commands() {
		if c.Prompt != "two" {
			continue
		}
		switch {
		case c.Code == code && c.Resume != "" && c.Starts == 0:
			refused++
		case c.Resume == "" && c.Starts == 1 && c.Status == daemon.Done:
			ran++
		default:
			t.Errorf("an unexpected command: %+v", c)
		}
	}
	if refused != 1 || ran != 1 {
		t.Errorf("%d commands were refused and %d ran, want one of each", refused, ran)
	}
	// The new conversation is the thread's from now on.
	f.d.RefuseResume("")
	f.wantConversation(f.must("three"), Resumed)
}

// The daemon can die because of the very request that got no answer. It has the
// command then, and starts it when it is back.
func TestSubmitKillsTheDaemon(t *testing.T) {
	f := startUnanswered(t, func(f *fixture, arrive func() error) {
		f.d.MaxJobs(0)
		if err := arrive(); err != nil {
			f.t.Error(err)
		}
		f.d.Kill()
	}, func(f *fixture) {
		f.d.MaxJobs(1)
		f.d.Restart()
	})
	f.must("zero")
	f.holds("one", nil)
	f.fails("one", "the awman daemon did not answer")
	f.until("the command to be cancelled or started", func() bool {
		return f.commandOf("one").Status == daemon.Cancelled || f.count("one/first") > 0
	})
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command that nobody follows is %s, and its agent acted %d times", c.Status, f.total())
	}
}

// A runner can lose the thread while it waits for an answer. The next owner's
// command is in the same awman session.
func TestSweepSparesTheNextOwner(t *testing.T) {
	f := startUnanswered(t, func(*fixture, func() error) {}, func(f *fixture) {
		if _, err := f.d.Client().Submit(context.Background(), "next owner", daemon.NewCommand{
			Session: f.d.Sessions()[0].ID, Agent: "claude", Prompt: "theirs", Profile: "t-thread-1",
			Labels: map[string]string{LabelTurn: "turn-99"},
		}); err != nil {
			f.t.Error(err)
		}
	})
	f.holds("theirs", nil)
	f.fails("one", "the awman daemon did not answer")
	if c := f.commandOf("theirs"); c.CancelAsked {
		t.Error("the runner cancelled a command of another turn")
	}
}

// A cancelled turn also breaks off the request that submits its command. awman
// can still read that request after it was asked what runs.
func TestCancelOvertakesTheSubmit(t *testing.T) {
	sent, arrive := make(chan struct{}), make(chan struct{})
	f := start(t, setup{api: func(_ *fixture, p *process) {
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if c.Prompt != "one" {
				return next(ctx)
			}
			type answer struct {
				c   daemon.Command
				err error
			}
			got := make(chan answer, 1)
			go func() {
				<-arrive
				c, err := next(context.Background())
				got <- answer{c, err}
			}()
			close(sent)
			select {
			case a := <-got:
				return a.c, a.err
			case <-ctx.Done():
				return daemon.Command{}, ctx.Err()
			}
		}
	}})
	f.must("zero")
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilClosed("the submit", sent)
	f.Cancel(turn)
	time.AfterFunc(100*time.Millisecond, func() { close(arrive) })
	f.end(turn, runtimetest.Cancelled)
	f.until("the command to be cancelled or started", func() bool {
		cs := f.d.Commands()
		return cs[len(cs)-1].Prompt == "one" && (cs[len(cs)-1].Status == daemon.Cancelled || f.count("one/first") > 0)
	})
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the turn is over, and its command is %s", c.Status)
	}
}

// Options.DaemonWait says for how long the daemon may be away in a turn. That
// holds while the agent works, and not in the moment after it.
func TestDaemonAwayAtTheEnd(t *testing.T) {
	var done, killed atomic.Bool
	f := start(t, setup{api: func(f *fixture, p *process) {
		p.events = func(ev daemon.Event) {
			if ev.Kind == daemon.EventDone {
				done.Store(true)
			}
		}
		p.command = func(_ context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
			if done.Load() && killed.CompareAndSwap(false, true) {
				f.d.Kill()
				time.AfterFunc(50*time.Millisecond, f.d.Restart)
			}
			return next()
		}
	}})
	f.agent("one", func(_ context.Context, run *daemontest.Run) error { run.Commit("c0ffee42"); return nil })
	f.must("one")
	if f.Refs()[RefCommit].Value != "c0ffee42" {
		t.Error("the pushed commit is not a ref")
	}
}

// A stream that is opened while the command is queued misses its first events, and awman
// holds back all others then. So the runner waits until the command has started.
func TestStreamWaitsForTheStart(t *testing.T) {
	var asked, early atomic.Int32
	f := start(t, setup{api: func(f *fixture, p *process) {
		p.command = func(_ context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
			c, err := next()
			if asked.Add(1) <= 3 {
				c.Status = daemon.Queued
			}
			return c, err
		}
		p.stream = func() {
			if asked.Load() <= 3 {
				early.Add(1)
			}
		}
	}})
	f.must("zero")
	if asked.Load() <= 3 || early.Load() != 0 {
		t.Errorf("awman was asked %d times how the command stands, and %d times too early for its events", asked.Load(), early.Load())
	}
}

// awman says in the stream that it runs a command again, in an event that the
// client leaves out. The runner has to notice all the same, and not only when
// the agent writes something.
func TestSilentSecondAttempt(t *testing.T) {
	var died, back atomic.Bool
	f := start(t, setup{api: func(f *fixture, p *process) {
		p.command = func(_ context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
			c, err := next()
			if err != nil && died.Load() && back.CompareAndSwap(false, true) {
				// The runner has seen that the daemon is away, and asks for the
				// events next.
				f.d.HoldLaunch(false)
				f.d.Restart()
			}
			return c, err
		}
	}})
	f.must("zero")
	release := make(chan struct{})
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return f.act(run, "late")
		}
	})
	f.d.HoldLaunch(true)
	turn := f.Submit("one")
	f.WaitEvent(turn, EventStart)
	died.Store(true)
	f.d.Kill()
	time.AfterFunc(300*time.Millisecond, func() { close(release) })
	f.failed(turn, errRerun.Error())
	if f.count("late") > 0 {
		t.Error("the second attempt acted, and the runner didn't stop it")
	}
}

// The client puts an empty line before a prompt with a dash, after the runner
// has checked the size.
func TestLongestPromptLikeAnOption(t *testing.T) {
	f := start(t, setup{})
	f.Wait(f.Submit("-" + strings.Repeat("x", daemon.MaxPrompt-1)))
	for _, c := range f.d.Commands() {
		if len(c.Prompt) > daemon.MaxPrompt {
			t.Errorf("awman got a prompt of %d bytes, and takes %d", len(c.Prompt), daemon.MaxPrompt)
		}
	}
}

// awman leaves a settings profile busy when a run in it ends before the agent
// has named its conversation, and then refuses every command with it. The
// runner that holds the thread closes the profile and submits once more, so
// the thread goes on, in the same conversation.
func TestProfileIsLeftBusy(t *testing.T) {
	f := start(t, setup{})
	f.must("one")
	f.d.ProfileSticks(true)
	f.holds("two", nil)
	turn := f.Submit("two")
	f.WaitEvent(turn, EventStart)
	f.until("the agent to start", func() bool { return f.d.Starts("two") == 1 })
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)

	f.acts("three")
	turn = f.must("three")
	f.wantStarts("three", 1)
	if got := find[Stop](f, turn, EventStop); got.Recovered != Resumed || got.Error != "" {
		t.Errorf("%s stops as %+v, want the same conversation and no error", turn, got)
	}
	var busy, closes int
	for _, c := range f.d.Commands() {
		switch {
		case c.Code == "settings_profile_busy" && c.Prompt == "three" && c.Starts == 0:
			busy++
		case c.Subcommand == "agents profile close" && c.Status == daemon.Done:
			closes++
		}
	}
	if busy != 1 || closes != 1 {
		t.Errorf("%d commands were refused as busy and %d closed the profile, want one of each", busy, closes)
	}
	// It is closed once per turn. A profile that stays busy fails the turn.
	f.d.ProfileSticks(false)
	f.must("four")
}
