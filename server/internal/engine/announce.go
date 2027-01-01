package engine

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// announceWithin is how long it may take to announce a commit. Only the queue driver
// of a program can need that long.
const announceWithin = 5 * time.Second

// committed announces what a transaction did, once it is committed: to the parts of
// this instance, to the runners that are connected here and to the other instances.
// The store calls it, so it is the only place that does this, whoever wrote. Never
// in the transaction: a notification there would make all commits of the database
// wait for each other.
//
// Nothing here can fail the call that wrote, which may even be cut off by now. What
// gets lost is found with the next sweep, poll or heartbeat. A mistake in one part,
// such as the queue driver of a program, is caught and doesn't keep the others back.
func (e *Engine) committed(ctx context.Context, did store.Committed) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), announceWithin)
	defer cancel()
	part := func(fn func(), about ...any) {
		_ = pace.Caught(e.log, "announcing a commit", func() error { fn(); return nil }, about...)
	}
	for _, w := range did.Wakes {
		part(func() {
			e.waits.woken(w.Thread)
			if e.o.Queue == nil {
				// It stays in this process, and another instance may have the runner that
				// is free. A driver reaches them itself.
				e.bus.Publish(bus.Work)
			}
		}, "thread", w.Thread)
		part(func() { _ = e.q.Wake(ctx, w) }, "thread", w.Thread)
	}
	if did.Events {
		part(func() { e.bus.Stored(did.Tenants) })
	}
	part(func() { e.tellRunning(ctx, did.Running) })
	if did.Deleted {
		part(func() { e.bus.Publish(bus.Deleted); e.nudgeDeletions() })
	}
	part(func() { e.out.Stored(did.Jobs) })
	part(func() { e.turns.add(did.Turns) })
	if slices.ContainsFunc(did.Decided, func(id string) bool { return !e.in.Waits(id) }) {
		// Those that wait here get their answer from the inbox next.
		part(func() { e.bus.Publish(bus.Decided) })
	}
}

// heard takes what the bus delivers. It is only a reason to look at the database:
// on Postgres, others than botcore can send it too. What this instance did
// itself, it has acted on already, and only its readers need to know.
func (e *Engine) heard(k bus.Kind, tenants []string, here bool) {
	e.Feed.Heard(k, tenants...)
	if here {
		return
	}
	defer e.traceWake(k).End()
	if k.Has(bus.Work) || k.Has(bus.Freed) && len(e.Runners.All()) > 0 {
		e.Nudge(context.Background())
	}
	if k.Has(bus.Deleted) {
		e.nudgeDeletions()
	}
	if k.Has(bus.Cancelled) {
		e.cancels.Poke()
	}
	if k.Has(bus.Decided) {
		e.in.Decided()
	}
}

// Cancel marks turns as cancelled. Their runners hear of it from committed.
func (e *Engine) Cancel(ctx context.Context, target model.CancelTarget) error {
	// With an error, there can be turns that were cancelled all the same.
	began := e.o.Tracer.Now()
	running, err := e.st.Cancel(ctx, target)
	e.traceCancel(ctx, began, running)
	// What still waits in the inbox is only marked, which no commit reports. It ends
	// when it is moved.
	e.in.Expect(target.Thread + target.Tree)
	return err
}

// tellRunning tells of running turns that were cancelled. The bus makes the other
// instances look too, also if a runner has a stream here: that one can be dead
// without anybody knowing yet, and the runner connected elsewhere. If all of it gets
// lost, a runner hears of it with its next heartbeat.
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
	err := pace.Caught(e.log, "telling a runner of a cancel", func() error {
		return rn.Conn.Send(ctx, model.Work{Cancel: &model.WorkCancel{Thread: r.Thread, Turn: r.Turn}})
	}, "runner", rn.ID, "thread", r.Thread)
	if err != nil && !errors.Is(err, pace.ErrCaught) {
		e.drop(rn, telemetry.DroppedStream)
	}
	return err
}

// watchCancels tells the runners here of turns that were cancelled at another
// instance, when the bus says that there are some.
func (e *Engine) watchCancels(ctx context.Context) {
	// Whom it told, and over which connection. Anyone can wake this as often as
	// they like, and a stream full of the same cancel has no room for turns.
	told := map[store.RunningTurn]*dispatch.Runner{}
	pace.Poller{Nudge: e.cancels, Log: e.log, Doing: "looking for cancelled turns"}.Run(ctx, func(ctx context.Context) (bool, error) {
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
				return false, err // the heartbeats bring them
			}
			for _, r := range cancelled {
				rn := runners[r.Owner]
				if told[r] == rn || e.tellCancelled(ctx, rn, r) == nil {
					now[r] = rn
				}
			}
		}
		told = now
		return false, nil
	})
}

// SlotFreed says that a runner has a free slot again, so that a waiting thread
// gets it now. The runner may be connected to another instance. If a dead stream
// here hides that, the sweep there finds the thread.
//
// This can't follow from the commit. The engine itself gives up threads that no
// runner here can run, and leaves them ready. If each of those made the queue look
// again, it would find the same thread at once, without an end.
func (e *Engine) SlotFreed(ctx context.Context, runner string) {
	e.Nudge(ctx)
	if e.Runners.ByID(runner) == nil {
		e.bus.Publish(bus.Freed)
	}
}

// BeginStep records the intent to run a step, or returns its outcome. A turn that
// parks gives its runner's slot back. spawnable is that of Turns.Begin.
func (e *Engine) BeginStep(ctx context.Context, l model.Lease, turnID, key string, spec model.StepSpec, spawnable func(runtime string) bool) (model.Outcome, error) {
	out, err := e.Turns.Begin(ctx, l, turnID, key, spec, spawnable)
	if err == nil && out.Parked {
		e.SlotFreed(ctx, l.Owner)
	}
	return out, err
}

// SaveRefs stores refs under the lease. With release, the runner gives the thread up,
// and its slot is free.
func (e *Engine) SaveRefs(ctx context.Context, l model.Lease, refs map[string]string, release bool, unstarted string) (int64, error) {
	last, err := e.Turns.SaveRefs(ctx, l, refs, release, unstarted)
	if err == nil && release {
		e.SlotFreed(ctx, l.Owner)
	}
	return last, err
}

// EarlyText checks a piece of text, and passes it on to the live readers here and,
// once, to the other instances that have readers for it. It doesn't wait for the
// bus: what that can't take now, the readers there get from the log.
func (e *Engine) EarlyText(ctx context.Context, l model.Lease, turn, key string, offset int64, text string) error {
	t, of, err := e.Turns.Early(ctx, l, turn, key, offset, text)
	if err != nil {
		return err
	}
	piece := feed.Text{EarlyText: t, Scope: of.Scope, Root: of.Root, Seen: of.Seen}
	e.Feed.Text(piece)
	e.bus.Text(piece)
	return nil
}
