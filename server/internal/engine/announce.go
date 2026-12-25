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
	bus bus.Bus
}

func (s *announced) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.appending(fn, func(fn func(store.Fenced) error) error { return s.Store.Fenced(ctx, l, fn) })
}

func (s *announced) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.appending(fn, func(fn func(store.Fenced) error) error { return s.Store.FencedTree(ctx, l, fn) })
}

func (s *announced) appending(fn func(store.Fenced) error, run func(func(store.Fenced) error) error) error {
	stored := false
	err := run(func(f store.Fenced) error { return fn(watched{f, &stored}) })
	if err == nil && stored {
		s.bus.Publish(bus.Stored)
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
}

func poke(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// Cancel marks turns as cancelled and tells the runners that run them. For
// one that is connected elsewhere, the bus makes the other instances look. If that
// gets lost, it hears of it with its next heartbeat.
func (e *Engine) Cancel(ctx context.Context, target store.CancelTarget) error {
	// With an error, there can be turns that were cancelled all the same.
	running, err := e.st.Cancel(ctx, target)
	elsewhere := false
	for _, r := range running {
		if rn := e.Runners.ByID(r.Owner); rn == nil {
			elsewhere = true
		} else {
			_ = tellCancelled(ctx, rn, r)
		}
	}
	if elsewhere {
		e.bus.Publish(bus.Cancelled)
	}
	return err
}

// tellCancelled tells a runner that is connected here. If that fails, it hears
// it with its next heartbeat.
func tellCancelled(ctx context.Context, rn *dispatch.Runner, r store.RunningTurn) error {
	return rn.Conn.Send(ctx, dispatch.Work{Cancel: &dispatch.Cancel{Thread: r.Thread, Turn: r.Turn}})
}

// watchCancels tells the runners here of turns that were cancelled at another
// instance, when the bus says that there are some.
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
				if told[r] == rn || tellCancelled(ctx, rn, r) == nil {
					now[r] = rn
				}
			}
		}
		told = now
	}
}

// SlotFreed says that a runner has a free slot again, so that a waiting thread
// gets it now. The runner may be connected to another instance.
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
