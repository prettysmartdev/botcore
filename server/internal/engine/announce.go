package engine

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// announced is a store that tells the bus what it stored, after the commit and
// never in the transaction: a notification there would make all commits of the
// database wait for each other.
type announced struct {
	store.Store
	bus       bus.Bus
	cancelled func() // says that a running turn was cancelled
	// asked hears whether the store answers.
	asked func(error)
	turns *turnLog
}

// Ready is what an instance asks all the time, so it tells of an outage.
func (s *announced) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	wakes, err := s.Store.Ready(ctx, runtimes, runners, limit, perTenant)
	s.asked(err)
	return wakes, err
}

func (s *announced) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.appending(fn, func(fn func(store.Fenced) error) error { return s.Store.Fenced(ctx, l, fn) })
}

func (s *announced) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.appending(fn, func(fn func(store.Fenced) error) error { return s.Store.FencedTree(ctx, l, fn) })
}

func (s *announced) appending(fn func(store.Fenced) error, run func(func(store.Fenced) error) error) error {
	stored, cancelled := false, false
	var turns []turnChange
	err := run(func(f store.Fenced) error {
		turns = nil // of a try that was rolled back
		err := fn(watched{f, &stored, &turns})
		cancelled = f.CancelledRunning()
		return err
	})
	if err == nil && stored {
		s.bus.Publish(bus.Stored)
	}
	if err == nil && cancelled {
		s.cancelled()
	}
	if err == nil {
		s.turns.add(turns)
	}
	return err
}

func (s *announced) Delete(ctx context.Context, thread string, tree bool) error {
	err := s.Store.Delete(ctx, thread, tree)
	if err == nil {
		s.bus.Publish(bus.Deleted)
	}
	return err
}

type watched struct {
	store.Fenced
	stored *bool
	turns  *[]turnChange
}

func (f watched) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	*f.stored = true
	return f.Fenced.Append(ctx, turn, stepKey, events...)
}

// tellingQueue tells the other instances of each wake.
type tellingQueue struct {
	driver.Queue
	bus bus.Bus
}

func (q tellingQueue) Wake(ctx context.Context, w driver.Wake) error {
	q.bus.Publish(bus.Work)
	return q.Queue.Wake(ctx, w)
}

// heard takes what the bus delivers. It is only a reason to look at the database:
// on Postgres, others than botcore can send it too. What this instance did
// itself, it has acted on already, and only its readers need to know.
func (e *Engine) heard(k bus.Kind, here bool) {
	e.Feed.Heard(k)
	if here {
		return
	}
	if k.Has(bus.Work) || k.Has(bus.Freed) && len(e.Runners.All()) > 0 {
		e.Nudge(context.Background())
	}
	if k.Has(bus.Deleted) {
		e.nudgeDeletions()
	}
	if k.Has(bus.Cancelled) {
		poke(e.cancels)
	}
	if k.Has(bus.Decided) {
		e.in.Decided()
	}
}

func poke(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// Cancel marks turns as cancelled and tells the runners that run them. The bus
// makes the other instances look too, also if a runner has a stream here: that one
// can be dead without anybody knowing yet, and the runner connected elsewhere. If
// all of it gets lost, a runner hears of it with its next heartbeat.
func (e *Engine) Cancel(ctx context.Context, target store.CancelTarget) error {
	// With an error, there can be turns that were cancelled all the same.
	running, err := e.st.Cancel(ctx, target)
	e.tellRunning(ctx, running)
	// What still waits in the inbox is only marked. It ends when it is moved.
	e.in.Expect(target.Thread + target.Tree)
	return err
}

// tellRunning tells of running turns that were cancelled.
func (e *Engine) tellRunning(ctx context.Context, running []store.RunningTurn) {
	for _, r := range running {
		if rn := e.Runners.ByID(r.Owner); rn != nil {
			_ = e.tellCancelled(ctx, rn, r)
		}
	}
	if len(running) > 0 {
		e.bus.Publish(bus.Cancelled)
	}
}

// tellCancelled tells a runner that is connected here. If its stream can't take
// that, it can't take a turn either and goes. A runner that is alive dials in
// again, and hears of the cancel with its next heartbeat.
func (e *Engine) tellCancelled(ctx context.Context, rn *dispatch.Runner, r store.RunningTurn) error {
	err := rn.Conn.Send(ctx, dispatch.Work{Cancel: &dispatch.Cancel{Thread: r.Thread, Turn: r.Turn}})
	if err != nil {
		e.Runners.Drop(rn)
	}
	return err
}

// childrenCancelled makes this instance and the others look whom to tell. The end
// of a turn can cancel those of its children.
func (e *Engine) childrenCancelled() {
	poke(e.cancels)
	e.bus.Publish(bus.Cancelled)
}

// watchCancels tells the runners here of turns that were cancelled at another
// instance or along with a parent's, when something says that there are some.
func (e *Engine) watchCancels(ctx context.Context) {
	// Whom it told, and over which connection. Anyone can wake this as often as
	// they like, and a stream full of the same cancel has no room for turns.
	told := map[store.RunningTurn]*dispatch.Runner{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.cancels:
		}
		runners := map[string]*dispatch.Runner{}
		for _, rn := range e.Runners.All() {
			runners[rn.ID] = rn
		}
		now := map[store.RunningTurn]*dispatch.Runner{}
		if len(runners) > 0 {
			cancelled, err := within(ctx, func(ctx context.Context) ([]store.RunningTurn, error) {
				return e.st.CancelledOf(ctx, slices.Collect(maps.Keys(runners)))
			})
			if err != nil {
				if ctx.Err() == nil {
					e.log.Error("engine: looking for cancelled turns", "err", err)
				}
				continue // the heartbeats bring them
			}
			for _, r := range cancelled {
				rn := runners[r.Owner]
				if told[r] == rn || e.tellCancelled(ctx, rn, r) == nil {
					now[r] = rn
				}
			}
		}
		told = now
	}
}

// SlotFreed says that a runner has a free slot again, so that a waiting thread
// gets it now. The runner may be connected to another instance. If a dead stream
// here hides that, the sweep there finds the thread.
func (e *Engine) SlotFreed(ctx context.Context, runner string) {
	e.Nudge(ctx)
	if e.Runners.ByID(runner) == nil {
		e.bus.Publish(bus.Freed)
	}
}

// EarlyText passes a piece of text on to the live readers here.
func (e *Engine) EarlyText(ctx context.Context, l model.Lease, turn, key string, offset int64, text string) error {
	arrived := time.Now()
	t, of, err := e.Turns.Early(ctx, l, turn, key, offset, text)
	if err != nil {
		return err
	}
	e.Feed.Text(feed.Text{EarlyText: t, Scope: of.Scope, Root: of.Root, Arrived: arrived})
	return nil
}
