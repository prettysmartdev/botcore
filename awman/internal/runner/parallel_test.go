package runner

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// team is an agent that makes several tool calls at once. Each call waits until
// the test lets it go on, or its sandbox goes, and tries to act in both cases.
type team struct {
	f     *fixture
	name  string
	calls []chan struct{}
	last  chan struct{} // closed to let the agent end, after its message
	said  chan struct{} // closed once the message is written
	ran   chan struct{} // closed when the agent starts
	gone  chan struct{} // closed when it returns

	mu   sync.Mutex
	run  *daemontest.Run
	errs []error // of the calls that didn't happen
}

func newTeam(f *fixture, name string, size int) *team {
	m := &team{
		f: f, name: name, calls: make([]chan struct{}, size),
		last: make(chan struct{}), said: make(chan struct{}), ran: make(chan struct{}), gone: make(chan struct{}),
	}
	for i := range m.calls {
		m.calls[i] = make(chan struct{})
	}
	f.agent(name, m.play)
	return m
}

func (m *team) id(i int) string { return fmt.Sprintf("%s/%d", m.name, i) }

func (m *team) play(ctx context.Context, run *daemontest.Run) error {
	m.mu.Lock()
	m.run = run
	m.mu.Unlock()
	close(m.ran) // panics if the prompt is ever started twice
	defer close(m.gone)
	var wg sync.WaitGroup
	for i, release := range m.calls {
		wg.Go(func() {
			run.Activity(daemon.ActivityToolUse, m.id(i))
			select {
			case <-release:
			case <-ctx.Done():
			}
			if err := m.f.act(run, m.id(i)); err != nil {
				m.mu.Lock()
				m.errs = append(m.errs, err)
				m.mu.Unlock()
			}
		})
	}
	wg.Wait()
	run.Message("all calls made")
	run.Output("all calls made")
	close(m.said)
	select {
	case <-m.last:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Where a round interrupts the turn.
const (
	beforeSubmit = iota // awman never gets the command
	duringSubmit        // awman has it, and the answer is on its way
	afterSome           // some calls were made, and some were not
	duringEnd           // all calls were made, and the agent is just ending
	points
)

// Whatever moment a turn is interrupted at, and in whatever way, no tool call of
// its agent takes effect twice, its prompt is not started again, and once the
// next turn starts nothing of it can act any more.
func TestInterruptedParallelCalls(t *testing.T) {
	for _, how := range []string{"crash", "kill", "cancel"} {
		t.Run(how, func(t *testing.T) {
			rnd := rand.New(rand.NewSource(27))
			for round := range 25 {
				// The first rounds make sure that every point has its turn.
				point, size := rnd.Intn(points), 2+rnd.Intn(5)
				if round < points {
					point = round
				}
				some := 1 + rnd.Intn(size-1)
				order := rnd.Perm(size)
				t.Run(fmt.Sprintf("%d point %d, %d of %d", round, point, some, size), func(t *testing.T) {
					t.Parallel()
					interrupted(t, how, point, some, order)
				})
			}
		})
	}
}

func interrupted(t *testing.T, how string, point, some int, order []int) {
	reached := make(chan struct{})
	hook := func(p *process) {
		p.submit = func(ctx context.Context, c daemon.NewCommand, next func(context.Context) (daemon.Command, error)) (daemon.Command, error) {
			if c.Prompt != "one" || point > duringSubmit {
				return next(ctx)
			}
			if point == duringSubmit {
				if _, err := next(ctx); err != nil {
					return daemon.Command{}, err
				}
			}
			close(reached)
			<-ctx.Done()
			return daemon.Command{}, ctx.Err()
		}
	}
	var f *fixture
	var p *process
	if how == "crash" {
		f, p = startCrashable(t)
		hook(p)
	} else {
		f = start(t, setup{o: Options{CancelWait: 400 * time.Millisecond}, api: func(_ *fixture, p *process) { hook(p) }})
	}
	one := newTeam(f, "one", len(order))
	turn := f.Submit("one")

	made := 0
	switch point {
	case beforeSubmit, duringSubmit:
		f.untilClosed("the submit", reached)
		if point == duringSubmit {
			f.untilClosed("the agent", one.ran)
		}
	case afterSome:
		f.untilClosed("the agent", one.ran)
		for _, i := range order[:some] {
			close(one.calls[i])
			f.untilDone(one.id(i))
		}
		made = some
	case duringEnd:
		f.untilClosed("the agent", one.ran)
		for i := range one.calls {
			close(one.calls[i])
		}
		f.untilClosed("the final message", one.said)
		made = len(order)
		close(one.last) // and now the end and the interruption are in a race
	}

	switch how {
	case "crash":
		f.crash(p)
	case "kill":
		f.Kill()
	case "cancel":
		f.Cancel(turn)
	}
	if how != "cancel" {
		f.fresh()
	}
	end := f.Wait(turn)
	f.wantNoLeak(turn, end)
	want := runtimetest.Failed
	if how == "cancel" {
		want = runtimetest.Cancelled
	}
	if end.Status != want && !(point == duringEnd && end.Status == runtimetest.Done) {
		t.Errorf("the turn ended as %s (%s), want %s", end.Status, end.Error, want)
	}
	// A runner that lives stops the agent before it lets go of the turn.
	if how != "crash" {
		f.wantNothingAlive()
	}

	two := newTeam(f, "two", 2)
	next := f.Submit("two")
	f.untilClosed("the next agent", two.ran)
	starts := 0
	if point != beforeSubmit {
		starts = 1
		if !isClosed(one.gone) {
			t.Error("the next agent started before the old one was gone")
		}
		// Now everything that the old agent waited for arrives. It is too late.
		for i := range one.calls {
			if err := f.act(one.run, one.id(i)); !errors.Is(err, daemontest.ErrGone) {
				t.Errorf("the old agent can still act: %v", err)
			}
		}
		one.mu.Lock()
		if len(one.errs) != len(order)-made {
			t.Errorf("%d calls were refused, want %d", len(one.errs), len(order)-made)
		}
		one.mu.Unlock()
	}
	for _, c := range two.calls {
		close(c)
	}
	close(two.last)
	f.end(next, runtimetest.Done)
	f.acts("three")
	f.must("three")

	wanted := []string{"two/0", "two/1", "three"}
	for i, n := range order {
		if i < made {
			wanted = append(wanted, one.id(n))
		}
	}
	f.want(t, wanted...)
	f.wantStarts("one", starts)
	f.wantStarts("two", 1)
	f.wantNothingAlive()
	f.wantSessions(1)
}
