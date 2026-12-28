package runner

import (
	"context"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// limited sets a runtime's turn_timeout.
func limited(d time.Duration) func(*config.Runtime) {
	return func(c *config.Runtime) { c.TurnTimeout = d }
}

// A sandbox that hangs is stopped when the turn has run for as long as the
// runtime allows. The turn fails with the setting's name, and the thread goes on in
// the same clone and conversation.
func TestTurnTimeout(t *testing.T) {
	f := start(t, setup{cfg: limited(300 * time.Millisecond)})
	f.holds("one", nil)
	turn := f.fails("one", `the turn was stopped because it ran for longer than turn_timeout = "300ms" of the runtime "coder" allows`)
	f.wantNothingAlive()
	if c := f.commandOf("one"); c.Status != daemon.Cancelled || !c.CancelAsked {
		t.Errorf("the command is %+v", c)
	}
	if got := find[Stop](f, turn, EventStop); got.Error != "turn_timeout" || got.Recovered != Fresh || got.Unsaved {
		t.Errorf("the turn stops as %+v", got)
	}
	f.acts("two")
	f.wantConversation(f.must("two"), Resumed)
	f.wantStarts("one", 1)
	f.want(t, "one/first", "two")
	f.wantSessions(1)
}

// What the stopped agent left is saved like that of any failed turn.
func TestTurnTimeoutKeepsTheFiles(t *testing.T) {
	f := start(t, setup{cfg: limited(300 * time.Millisecond)})
	f.agent("one", func(ctx context.Context, run *daemontest.Run) error {
		if err := run.Write("half of it"); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	f.fails("one", "turn_timeout")
	if f.Refs()[RefSnapshot].Value == "" {
		t.Error("the thread has no snapshot of the stopped turn's files")
	}
}

// A turn that ends in time is as without a limit, and the limit of one turn does
// nothing to the next.
func TestTurnEndsInTime(t *testing.T) {
	f := start(t, setup{cfg: limited(700 * time.Millisecond)})
	for _, prompt := range []string{"one", "two", "three"} {
		f.agent(prompt, func(ctx context.Context, run *daemontest.Run) error {
			select {
			case <-time.After(300 * time.Millisecond):
				return f.act(run, prompt)
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if got := find[Stop](f, f.must(prompt), EventStop); got.Error != "" {
			t.Errorf("%s stops as %+v", prompt, got)
		}
	}
	f.want(t, "one", "two", "three")
}

// With a journal, a turn that was cut off runs again. One that reached the limit
// does not, here or on another runner.
func TestJournaledTurnTimeout(t *testing.T) {
	f := start(t, setup{cfg: func(c *config.Runtime) { journaled(c); c.TurnTimeout = 300 * time.Millisecond }})
	f.holds("one", nil)
	turn := f.fails("one", `turn_timeout = "300ms"`)
	f.wantNothingAlive()
	if got := find[Stop](f, turn, EventStop); got.Error != "turn_timeout" {
		t.Errorf("the turn stops as %+v", got)
	}
	f.Stop()
	f.fresh()
	time.Sleep(50 * time.Millisecond)
	f.wantStarts("one", 1)
	f.want(t, "one/first")
}

// The limit is one for all the commands of a turn. An agent whose sandbox is
// taken down again and again doesn't get it anew each time.
func TestTurnTimeoutCountsEveryStart(t *testing.T) {
	const limit = 600 * time.Millisecond
	f := start(t, setup{cfg: func(c *config.Runtime) { journaled(c); c.TurnTimeout = limit }})
	f.agent("one", func(ctx context.Context, _ *daemontest.Run) error {
		select {
		case <-time.After(limit * 2 / 3):
			return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	f.fails("one", "turn_timeout")
	f.wantStarts("one", 2)
	f.wantNothingAlive()
}

// awman may be slow to stop an agent. The turn has failed all the same once the
// runner has waited as for any other, and what is left is stopped before the
// thread's next turn starts.
func TestTurnTimeoutWithASlowStop(t *testing.T) {
	f := start(t, setup{cfg: limited(time.Second), o: Options{StopWait: 50 * time.Millisecond}})
	f.d.SlowCancel(500 * time.Millisecond)
	f.holds("one", nil)
	f.fails("one", "turn_timeout")
	f.acts("two") // fails if the other sandbox still runs
	f.must("two")
}

// A turn that is cancelled is cancelled, whatever its limit.
func TestCancelBeforeTheTimeout(t *testing.T) {
	f := start(t, setup{cfg: limited(time.Minute)})
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.wantNothingAlive()
}

// The agent can be done just before the limit, when the runner doesn't know it yet. Its work
// is done and pushed then, so the turn has not failed: somebody would have it done again.
func TestDoneJustBeforeTheTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	f := start(t, setup{cfg: limited(limit), api: func(f *fixture, p *process) {
		// awman says that the command runs until the limit is over, though it has ended.
		var began time.Time
		p.command = func(_ context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
			c, err := next()
			if began.IsZero() {
				began = time.Now()
			}
			if c.Ended() && time.Since(began) < limit*3/2 {
				c.Status, c.Result = daemon.Running, nil
			}
			return c, err
		}
	}})
	f.acts("one")
	turn := f.must("one")
	if got := find[Stop](f, turn, EventStop); got.Error != "" {
		t.Errorf("the turn stops as %+v", got)
	}
	f.want(t, "one")
}

func TestShort(t *testing.T) {
	for d, want := range map[time.Duration]string{
		2 * time.Hour: "2h", 10 * time.Minute: "10m", 90 * time.Minute: "1h30m", 90 * time.Second: "1m30s",
		time.Hour + time.Second: "1h0m1s", 20 * time.Second: "20s", 300 * time.Millisecond: "300ms",
	} {
		if got := short(d); got != want {
			t.Errorf("%v is %q, want %q", d, got, want)
		}
	}
}
