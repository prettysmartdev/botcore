package runner

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/journal/fakeaw"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// expire ends the lease of the thread's session, as if the runner had not renewed it.
func (f *fixture) expire() {
	f.t.Helper()
	all := f.d.Sessions()
	if !f.d.ExpireLease(all[len(all)-1].ID) {
		f.t.Error("nobody held a lease on the session, so this test shows nothing")
	}
}

// expireOnce is expire for the first of many calls.
func (f *fixture) expireOnce() func() {
	var once sync.Once
	return func() { once.Do(f.expire) }
}

// wantCode checks how the only command of a prompt ended, with awman's reason.
func (f *fixture) wantCode(prompt, status, code string) {
	f.t.Helper()
	if c := f.commandOf(prompt); c.Status != status || c.Code != code {
		f.t.Errorf("the command ended as %s (%s), want %s (%s)", c.Status, c.Code, status, code)
	}
}

// Nobody comes for the sandbox of a runner that died. It is gone all the same,
// before botcore gives the thread to another runner, which can be on another
// machine.
func TestDeadRunnersSandbox(t *testing.T) {
	var p *process
	f := start(t, setup{api: func(_ *fixture, q *process) { p = q }})
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	died := time.Now()
	f.until("the sandbox to go", func() bool { return len(f.d.Alive()) == 0 })
	// botcore's lease was renewed when the runner died, at the latest.
	times, err := f.o.Lease(runtimetestLease)
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(died); took > times.Awman+times.Botcore-times.Gone+time.Second {
		t.Errorf("the sandbox was gone after %v, and awman's lease is %v long", took, times.Awman)
	}
	f.until("the command to end", func() bool { return f.commandOf("one").Status == daemon.Cancelled })
	f.wantCode("one", daemon.Cancelled, daemon.LeaseExpired)
	f.fresh()
	f.failed(turn, "lost its runner")
	f.acts("two")
	f.must("two")
	f.want(t, "one/first", "two")
}

// runtimetestLease is the length of the lease that runtimetest gives.
const runtimetestLease = 5 * time.Second

// A command that takes longer than a lease keeps its sandbox, since the runner renews
// the lease. Between turns nobody holds one.
func TestLeaseIsRenewed(t *testing.T) {
	f := start(t, setup{})
	release := make(chan struct{})
	f.holds("one", release)
	turn := f.Submit("one")
	f.untilDone("one/first")
	time.Sleep(2500 * time.Millisecond)
	if s := f.wantSessions(1)[0]; s.LeaseState != daemon.LeaseHeld {
		t.Errorf("the lease is %q while the agent works", s.LeaseState)
	}
	close(release)
	f.end(turn, runtimetest.Done)
	f.until("the lease to be given up", func() bool { return f.d.Sessions()[0].LeaseState == daemon.LeaseFreed })
	f.want(t, "one/first", "one/second")
}

// Each turn has a lease of its own, with a higher epoch than all before it, and the
// next runner's are higher still.
func TestEpochsRise(t *testing.T) {
	var mu sync.Mutex
	var claimed []uint64
	f := start(t, setup{api: func(_ *fixture, p *process) {
		p.claim = func(_ context.Context, l daemon.Lease) error {
			mu.Lock()
			defer mu.Unlock()
			claimed = append(claimed, l.Epoch)
			return nil
		}
	}})
	for _, prompt := range []string{"one", "two"} {
		f.must(prompt)
	}
	f.Stop()
	f.fresh()
	f.must("three")
	var epochs []uint64
	for _, c := range f.d.Commands() {
		epochs = append(epochs, c.Epoch)
		if c.OnRestart != "" {
			t.Errorf("the command asks awman to %q it after a restart", c.OnRestart)
		}
	}
	if len(epochs) != 3 || !slices.IsSorted(epochs) || len(slices.Compact(slices.Clone(epochs))) != 3 {
		t.Errorf("the commands ran under the epochs %v, want three that rise", epochs)
	}
	first, _ := lease.Split(epochs[0])
	last, count := lease.Split(epochs[2])
	if last <= first || count == 0 {
		t.Errorf("the epochs of botcore are %d and then %d", first, last)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.IsSorted(claimed) {
		t.Errorf("the runner claimed %v", claimed)
	}
}

// The runner can stand still, or lose awman, for longer than its lease. awman stops the
// agent then. Without a journal that is the turn's end, and it is an honest one.
func TestLeaseRunsOut(t *testing.T) {
	var cut atomic.Bool
	f := start(t, setup{api: func(_ *fixture, p *process) {
		p.claim = func(context.Context, daemon.Lease) error {
			if cut.Load() {
				return errors.New("no answer")
			}
			return nil
		}
	}})
	f.holds("one", nil)
	turn := f.Submit("one")
	f.untilDone("one/first")
	cut.Store(true)
	f.until("the sandbox to go", func() bool { return len(f.d.Alive()) == 0 })
	cut.Store(false)
	f.failed(turn, "awman stopped the agent's command before it was done (lease_expired)")
	if s := find[Stop](f, turn, EventStop); s.Error != daemon.LeaseExpired {
		t.Errorf("stop is %+v", s)
	}
	f.wantCode("one", daemon.Cancelled, daemon.LeaseExpired)
	f.acts("two")
	f.wantConversation(f.must("two"), Resumed)
	f.wantStarts("one", 1)
	f.want(t, "one/first", "two")
	f.wantSessions(1)
}

// With a journal the turn takes another lease, and goes on where it was.
func TestLeaseRunsOutWithAJournal(t *testing.T) {
	for name, tc := range map[string]struct {
		what, key string
		acted     int
	}{
		"before the act": {fakeaw.Began, "a", 0},
		"after the act":  {fakeaw.Ran, "a", 1},
		"act stored":     {fakeaw.Stored, "a", 1},
		"at the end":     {fakeaw.Ran, "model/2", 1},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.says("one", "act:a:first")
			expire := x.expireOnce()
			x.watch(func(m fakeaw.Moment, die func()) {
				if m.What == tc.what && m.Key == tc.key {
					expire()
				}
			})
			turn := x.must("one")
			if n := x.count("first"); n != tc.acted {
				t.Errorf("the act was done %d times, want %d", n, tc.acted)
			}
			x.wantStarts("one", 2)
			if got := find[Stop](x.fixture, turn, EventStop); got != (Stop{Recovered: Replayed, Pushed: got.Pushed}) {
				t.Errorf("stop is %+v", got)
			}
			cs := x.d.Commands()
			if cs[0].Code != daemon.LeaseExpired || cs[1].Epoch <= cs[0].Epoch {
				t.Errorf("the commands are %+v", cs)
			}
			x.wantNothingAlive()
		})
	}
}

// awman can be started again at any moment of a journaled turn. It runs no prompt a
// second time, and the turn goes on by itself.
func TestHostedAwmanRestarts(t *testing.T) {
	for name, tc := range map[string]struct {
		what, key string
		acted     int
	}{
		"before the model": {fakeaw.Began, "model/1", 1},
		"before the act":   {fakeaw.Began, "a", 0},
		"after the act":    {fakeaw.Ran, "a", 1},
		"act stored":       {fakeaw.Stored, "a", 1},
		"at the end":       {fakeaw.Ran, "model/2", 1},
	} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.says("one", "act:a:first")
			var once sync.Once
			x.watch(func(m fakeaw.Moment, die func()) {
				if m.What == tc.what && m.Key == tc.key {
					once.Do(x.d.Restart)
				}
			})
			x.must("one")
			if n := x.count("first"); n != tc.acted {
				t.Errorf("the act was done %d times, want %d", n, tc.acted)
			}
			for _, c := range x.d.Commands() {
				if c.Attempt != 1 || c.Starts != 1 {
					t.Errorf("a command was started more than once: %+v", c)
				}
			}
			x.wantStarts("one", 2)
			x.wantNothingAlive()
		})
	}
}

// The lease can end between two requests. awman did nothing for the one that comes
// after that, so the runner takes another lease and asks again.
func TestLeaseEndsBeforeARequest(t *testing.T) {
	t.Run("submit", func(t *testing.T) {
		var expire func()
		f := start(t, setup{api: func(f *fixture, p *process) {
			expire = f.expireOnce()
			p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
				expire()
				return next(ctx)
			}
		}})
		f.acts("one")
		f.must("one")
		f.want(t, "one")
	})
	t.Run("snapshot of a turn", func(t *testing.T) {
		f := start(t, setup{api: func(f *fixture, p *process) { p.take = f.expireOnce() }})
		f.writes("one", "v1", errors.New("the agent gave up"))
		f.fails("one", "failed in awman")
		f.wantSnapshot("v1")
	})
	t.Run("snapshot of a call", func(t *testing.T) {
		x := startHosted(t, setup{api: func(f *fixture, p *process) { p.take = f.expireOnce() }})
		x.says("one", "act:a:first")
		x.must("one")
		x.want(t, "first") // its output was saved after that
		if strings.Contains(x.lastAsked(), cutOff) {
			t.Error("the call counts as cut off")
		}
	})
	t.Run("closing the profile", func(t *testing.T) {
		var armed atomic.Bool
		f := start(t, setup{api: func(f *fixture, p *process) {
			expire := f.expireOnce()
			var refused atomic.Bool
			p.command = func(_ context.Context, _ string, next func() (daemon.Command, error)) (daemon.Command, error) {
				c, err := next()
				if c.Result != nil && c.Result.FailureCode == profileBusy {
					refused.Store(true)
				}
				return c, err
			}
			p.unfinished = func(next func() ([]daemon.Command, error)) ([]daemon.Command, error) {
				left, err := next()
				if armed.Load() && refused.Load() {
					expire()
				}
				return left, err
			}
		}})
		f.must("one")
		f.d.ProfileSticks(true)
		f.holds("two", nil)
		turn := f.Submit("two")
		f.untilDone("two/first")
		f.Cancel(turn)
		f.end(turn, runtimetest.Cancelled)
		armed.Store(true)
		f.acts("three")
		f.must("three")
		f.want(t, "two/first", "three")
	})
}

// A lease that ends between two requests costs a turn none of the commands that it gets
// if they are interrupted.
func TestRefusalsAreNoStarts(t *testing.T) {
	var submits, expired atomic.Int32
	x := startHosted(t, setup{api: func(f *fixture, p *process) {
		p.submit = func(ctx context.Context, _ daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if submits.Add(1)%2 == 1 {
				f.expire()
				expired.Add(1)
			}
			return next(ctx)
		}
	}})
	x.says("one", "act:a:first")
	n := 0
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		if n++; n < maxStarts {
			return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
		}
		return x.aw(ctx, run)
	})
	x.must("one")
	x.wantStarts("one", maxStarts)
	x.want(t, "first")
	if got := expired.Load(); got != maxStarts {
		t.Errorf("the lease ended %d times before a command, want %d", got, maxStarts)
	}
}

// awman says how a command ended before the runner has noticed that the lease is over.
// The next command goes in with a new lease at once.
func TestCommandSaysThatTheLeaseIsOver(t *testing.T) {
	x := startHosted(t, setup{})
	x.says("one", "act:a:first")
	expire := x.expireOnce()
	x.watch(func(m fakeaw.Moment, _ func()) {
		if m.What == fakeaw.Began && m.Key == "model/1" {
			expire()
		}
	})
	x.must("one")
	if n := len(x.d.Commands()); n != 2 || strings.Contains(x.log.String(), "awman did not take the agent's command") {
		t.Errorf("awman had %d commands, or refused one", n)
	}
}

// An awman without leases takes no notice of the one that a request names, so nothing
// would stop a sandbox in time. The runner starts nothing beside it.
func TestAwmanWithoutLeases(t *testing.T) {
	const want = "has no leases for sessions (session_leases)"
	t.Run("from the start", func(t *testing.T) {
		f := start(t, setup{api: func(f *fixture, _ *process) { f.d.LeasesOff(true) }})
		f.fails("one", want)
		f.wantSessions(0)
		f.d.LeasesOff(false)
		f.must("two")
		f.wantStarts("one", 0)
	})
	t.Run("between two turns", func(t *testing.T) {
		f := start(t, setup{})
		f.must("one")
		f.d.LeasesOff(true)
		f.d.Restart()
		f.fails("two", want)
		f.wantStarts("two", 0)
		f.d.LeasesOff(false)
		f.d.Restart()
		f.must("three")
	})
	t.Run("while the agent works", func(t *testing.T) {
		f := start(t, setup{})
		f.holds("one", nil)
		turn := f.Submit("one")
		f.untilDone("one/first")
		f.d.LeasesOff(true)
		f.failed(turn, want)
		f.wantNothingAlive()
	})
	t.Run("in what it says of a new session", func(t *testing.T) {
		f := start(t, setup{api: func(f *fixture, p *process) {
			p.create = func(s daemon.Session) daemon.Session {
				s.Epoch, s.LeaseState = daemon.NoLease, ""
				return s
			}
		}})
		f.fails("one", want)
		f.wantStarts("one", 0)
	})
}

// takes has another owner claim the thread's session, as a runner with a later epoch of
// botcore would.
func (f *fixture) takes(epoch uint64) {
	f.t.Helper()
	l := daemon.Lease{Owner: "another", Epoch: epoch, TTL: time.Minute}
	if _, err := f.d.Client().Claim(f.t.Context(), f.d.Sessions()[0].ID, l); err != nil {
		f.t.Fatal(err)
	}
}

// A runner whose thread belongs to a later owner starts nothing, whatever it still
// believes, and does nothing to what the later owner runs.
func TestLaterOwnerKeepsTheSession(t *testing.T) {
	t.Run("between two turns", func(t *testing.T) {
		f := start(t, setup{})
		f.must("one")
		f.takes(1 << 40)
		f.fails("two", errTaken.Error())
		f.wantStarts("two", 0)
		if s := f.wantSessions(1)[0]; s.Owner != "another" || s.LeaseState != daemon.LeaseHeld {
			t.Errorf("the session is %+v", s)
		}
	})
	t.Run("while the agent works", func(t *testing.T) {
		f := start(t, setup{})
		f.holds("one", nil)
		turn := f.Submit("one")
		f.untilDone("one/first")
		f.takes(1 << 40)
		f.wantNothingAlive()
		f.failed(turn, "(lease_lost)")
		if s := f.wantSessions(1)[0]; s.Owner != "another" || s.LeaseState != daemon.LeaseHeld {
			t.Errorf("the session is %+v", s)
		}
		f.want(t, "one/first")
	})
	t.Run("with a journal", func(t *testing.T) {
		x := startHosted(t, setup{})
		x.says("one", "act:a:first")
		var once sync.Once
		x.watch(func(m fakeaw.Moment, _ func()) {
			if m.What == fakeaw.Stored && m.Key == "a" {
				once.Do(func() { x.takes(1 << 40) })
			}
		})
		x.fails("one", errTaken.Error())
		x.wantStarts("one", 1)
		x.want(t, "first")
	})
}

// An earlier owner's clone is still being made. awman stops that when its lease ends, so
// the runner doesn't wait for it, and makes its own.
func TestUnfinishedCloneOfAnEarlierOwner(t *testing.T) {
	ready := make(chan struct{})
	f := start(t, setup{api: func(f *fixture, p *process) {
		f.slowly(ready)
		if _, err := p.CreateSession(t.Context(), "theirs", daemon.NewSession{
			Repo: testRepo, Branch: "botcore/" + thread, Push: true, Labels: map[string]string{LabelThread: thread},
			Lease: &daemon.Lease{Owner: "earlier", Epoch: 1, TTL: time.Minute},
		}); err != nil {
			t.Fatal(err)
		}
		f.d.Setup(nil)
	}})
	defer close(ready)
	f.must("one")
	f.wantSecondClone("one")
}

// A deleted thread's session is closed also if its last owner still has the lease.
func TestDeletedClosesALeasedSession(t *testing.T) {
	f := start(t, setup{})
	f.must("one")
	f.Stop()
	f.takes(1 << 40)
	r := New(f.cfg, f.d.Client(), f.o)
	for range 2 {
		if err := r.Deleted(t.Context(), runtime.Thread{ID: f.ID()}); err != nil {
			t.Error(err)
		}
	}
	if s := f.wantSessions(1)[0]; s.Status != "closed" {
		t.Errorf("the session is %s", s.Status)
	}
}

// awman can call a command done whose work it never pushed. An agent with a journal
// goes in once more, does nothing again, and awman pushes after it.
func TestHostedWorkIsPushedAfterAll(t *testing.T) {
	for name, tc := range map[string]struct {
		always bool
		starts int
	}{"once": {false, 2}, "always": {true, maxStarts}} {
		t.Run(name, func(t *testing.T) {
			x := startHosted(t, setup{})
			x.says("one", "act:a:first")
			x.d.SkipPush(true)
			n := 0
			x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
				if n++; n > 1 && !tc.always {
					x.d.SkipPush(false)
				}
				run.Commit("c0ffee42")
				return x.aw(ctx, run)
			})
			if tc.always {
				turn := x.fails("one", "without pushing its work")
				if s := find[Stop](x.fixture, turn, EventStop); s.Pushed || s.Error != "not_pushed" {
					t.Errorf("stop is %+v", s)
				}
				if x.Refs()[RefSnapshot].Value == "" {
					t.Error("the work is in no snapshot")
				}
			} else {
				x.must("one")
				if got := x.Refs()[RefCommit].Value; got != "c0ffee42" {
					t.Errorf("the commit is %q", got)
				}
			}
			x.wantStarts("one", tc.starts)
			x.want(t, "first")
		})
	}
}

func TestCounts(t *testing.T) {
	epoch := func(botcore int64, n uint64) uint64 {
		t.Helper()
		e, err := lease.Epoch(botcore, n)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	var c counts
	next := func(botcore int64, seen, want uint64) {
		t.Helper()
		if got, err := c.next(runtime.Thread{ID: "a", Epoch: botcore}, seen); err != nil || got != want {
			t.Errorf("after %d the epoch is %d, %v, want %d", seen, got, err, want)
		}
	}
	refused := func(botcore int64, seen uint64, want error) {
		t.Helper()
		if got, err := c.next(runtime.Thread{ID: "a", Epoch: botcore}, seen); err == nil || want != nil && !errors.Is(err, want) {
			t.Errorf("after %d the epoch is %d, %v, want an error", seen, got, err)
		}
	}
	next(3, daemon.NoLease, epoch(3, 1))
	next(3, daemon.NoLease, epoch(3, 2))  // also if awman says nothing of the last one
	next(3, epoch(3, 7), epoch(3, 8))     // a process before this one had the thread
	next(3, epoch(3, 2), epoch(3, 9))     // an old record
	next(3, epoch(2, 100), epoch(3, 10))  // an earlier owner
	next(3, 3, epoch(3, 11))              // an epoch from before there were leases
	refused(3, epoch(4, 1), errTaken)     // a later owner
	refused(3, daemon.MaxEpoch, errTaken) // somebody else altogether
	next(3, daemon.NoLease, epoch(3, 12)) // and a refusal takes no number
	next(5, epoch(3, 12), epoch(5, 1))    // the runner has the thread again
	c.forget(runtime.Thread{ID: "a", Epoch: 3})
	next(5, daemon.NoLease, epoch(5, 2)) // forget was for another epoch
	c.forget(runtime.Thread{ID: "a", Epoch: 5})
	next(5, epoch(5, 2), epoch(5, 3))
	refused(5, epoch(5, lease.MaxCount), nil) // all are used up
	refused(-1, daemon.NoLease, nil)
}

// awman comes back when most of its lease is over. The runner renews the lease before it
// starts the agent again: with what was left of it, the next renewal came too late, awman
// ended the agent, and that took one of the turn's starts.
func TestAwmanReturnsLateInItsLease(t *testing.T) {
	var mu sync.Mutex
	var last time.Time
	var ttl time.Duration
	cut := false
	x := startHosted(t, setup{api: func(_ *fixture, p *process) {
		p.claim = func(_ context.Context, l daemon.Lease) error {
			mu.Lock()
			defer mu.Unlock()
			if cut {
				return errors.New("no answer")
			}
			last, ttl = time.Now(), l.TTL
			return nil
		}
	}})
	x.says("one", "act:a:first")
	var starts atomic.Int32
	x.d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		switch starts.Add(1) {
		case 1:
			return &daemontest.Failure{Code: "agent_turn_failed", Message: "the agent exited with status 137"}
		case 2:
			go func() {
				mu.Lock()
				cut = true
				back := last.Add(ttl * 8 / 10)
				mu.Unlock()
				time.Sleep(time.Until(back))
				mu.Lock()
				cut = false
				mu.Unlock()
				x.d.Restart()
			}()
			<-ctx.Done()
			return ctx.Err()
		}
		mu.Lock()
		works := ttl / 2
		mu.Unlock()
		select {
		case <-time.After(works):
		case <-ctx.Done():
			return ctx.Err()
		}
		return x.aw(ctx, run)
	})
	turn := x.Submit("one")
	x.until("the turn to end", func() bool { return starts.Load() >= 3 && len(x.d.Alive()) == 0 })
	time.Sleep(200 * time.Millisecond)
	for _, c := range x.d.Commands() {
		t.Logf("command %s %s %s", c.ID, c.Status, c.Code)
	}
	x.end(turn, runtimetest.Done)
}
