package engine

import (
	"context"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// announced is a store that tells the bus what it stored, after the commit and
// never in the transaction: a notification there would make all commits of the
// database wait for each other.
type announced struct {
	store.Store
	bus bus.Bus
}

// SetQueue gives the store the queue. Wakes for the built-in one also go to
// other instances, which may have the runner that is free. Another driver
// reaches them itself.
func (s *announced) SetQueue(q driver.Queue) {
	if q.Info().Name == "builtin" {
		q = tellingQueue{q, s.bus}
	}
	s.Store.SetQueue(q)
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
		s.bus.Publish(bus.Message{Stored: true})
	}
	return err
}

func (s *announced) Delete(ctx context.Context, thread string, tree bool) error {
	err := s.Store.Delete(ctx, thread, tree)
	if err == nil {
		s.bus.Publish(bus.Message{Deleted: true})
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

type tellingQueue struct {
	driver.Queue
	bus bus.Bus
}

func (q tellingQueue) Wake(ctx context.Context, tx driver.Tx, w driver.Wake) error {
	q.bus.Publish(bus.Message{Work: true})
	return q.Queue.Wake(ctx, tx, w)
}

// heard takes what the bus delivers. What this instance did itself, it has
// acted on already, and only its readers need to know.
func (e *Engine) heard(m bus.Message, here bool) {
	e.Feed.Heard(m)
	if here {
		return
	}
	if m.Work {
		e.Nudge(context.Background())
	}
	if m.Deleted {
		e.nudgeDeletions()
	}
	if c := m.Cancel; c != nil {
		e.tellCancelled(context.Background(), store.RunningTurn{Owner: c.Runner, Thread: c.Thread, Turn: c.Turn})
	}
}

// tellCancelled tells a runner that is connected here. If that fails, it hears
// it with its next heartbeat.
func (e *Engine) tellCancelled(ctx context.Context, r store.RunningTurn) (here bool) {
	rn := e.Runners.ByID(r.Owner)
	if rn != nil {
		_ = rn.Conn.Send(ctx, dispatch.Work{Cancel: &dispatch.Cancel{Thread: r.Thread, Turn: r.Turn}})
	}
	return rn != nil
}

// EarlyText passes a piece of text on to live readers.
func (e *Engine) EarlyText(ctx context.Context, l model.Lease, turn, key string, offset int64, text string) error {
	t, th, err := e.Turns.Early(ctx, l, turn, key, offset, text)
	if err != nil {
		return err
	}
	e.bus.Publish(bus.Message{Text: &bus.Text{EarlyText: t, Scope: th.Scope, Root: th.RootID}})
	return nil
}
