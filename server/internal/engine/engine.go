// Package engine owns the mechanics of botcore: the turn engine, the
// queue and the dispatcher, and their goroutines. It knows nothing about
// who is calling or over what, and trusts the command layer to have
// checked access.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// Options configure an engine.
type Options struct {
	LeaseTTL      time.Duration
	SweepInterval time.Duration
	Workers       int
	MaxAttempts   int
	Tree          model.TreeLimits
	// AskHoldLimit is how long a question may hold a runner whose runtime
	// can't park. 0 means the default.
	AskHoldLimit time.Duration
	// DeletionRedelivery is how long a runner has to confirm a deletion
	// before it is sent again. 0 means a minute.
	DeletionRedelivery time.Duration
	// Queue carries the wakes instead of the built-in queue. The engine sweeps
	// over ready threads besides, whatever the driver does.
	Queue driver.Queue
	// Outbox is where the jobs in the outbox go.
	Outbox []outbox.Target
	// OutboxRedelivery is how long an instance has the jobs it took to send. 0
	// means a minute.
	OutboxRedelivery time.Duration
	// Bus names the bus between instances. Empty is the best one that the
	// database has.
	Bus string
	// PollInterval is how often to look for events for live readers without
	// being told. 0 means a second.
	PollInterval time.Duration
	// CatchUps is how many reads of the database for single live readers may run
	// at once, and TenantCatchUps how many of them for one tenant. 0 means the
	// defaults of the feed.
	CatchUps, TenantCatchUps int
	Logger                   *slog.Logger
}

// Engine is one instance's mechanics.
type Engine struct {
	Turns   *turn.Turns
	Runners *dispatch.Registry
	Feed    *feed.Feed

	st    store.Store
	bus   bus.Bus
	q     driver.Queue
	out   *outbox.Outbox
	in    *inbox.Inbox
	o     Options
	log   *slog.Logger
	owner string // this instance, as the owner of threads it settles itself

	deletions chan struct{} // says to look for deletions now
	waits     *waiting
}

// New checks the options and connects the parts. Nothing runs until Run.
func New(st store.Store, o Options) (*Engine, error) {
	if o.Workers < 1 {
		return nil, fmt.Errorf("the number of workers must be at least 1")
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.SweepInterval <= 0 {
		o.SweepInterval = time.Second
	}
	if o.DeletionRedelivery <= 0 {
		o.DeletionRedelivery = time.Minute
	}
	st.SetLease(o.LeaseTTL)
	told := &announced{Store: st}
	st = told
	turns, err := turn.New(st, turn.Options{LeaseTTL: o.LeaseTTL, MaxAttempts: o.MaxAttempts, Tree: o.Tree,
		HoldLimit: o.AskHoldLimit, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	e := &Engine{Turns: turns, Runners: dispatch.NewRegistry(), st: st, o: o, log: o.Logger, deletions: make(chan struct{}, 1), waits: newWaiting(),
		Feed: feed.New(st, feed.Options{Poll: o.PollInterval, CatchUps: o.CatchUps, TenantCatchUps: o.TenantCatchUps, Logger: o.Logger})}
	if e.bus, err = bus.New(o.Bus, st.Notifier(), e.heard, o.Logger); err != nil {
		return nil, err
	}
	told.bus = e.bus
	id := make([]byte, 6)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	e.owner = "botcore/" + hex.EncodeToString(id)
	e.q = queue.New(st, queue.Options{Sweep: o.SweepInterval, Runtimes: e.available,
		Runners: e.Runners.IDs, Driver: o.Queue, Logger: o.Logger})
	e.out, err = outbox.New(st, outbox.Options{Targets: o.Outbox, Sweep: o.SweepInterval, Redelivery: o.OutboxRedelivery,
		Retry: o.SweepInterval, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	e.in = inbox.New(st, inbox.Options{Idle: min(inbox.DefaultIdle, o.SweepInterval), Retry: o.SweepInterval, Logger: o.Logger})
	noted := noting{e.q, e.waits}
	if o.Queue == nil {
		// A wake that stays in this process also goes to the other instances,
		// which may have the runner that is free. A driver reaches them itself.
		st.SetQueue(tellingQueue{noted, e.bus})
	} else {
		st.SetQueue(noted)
	}
	return e, nil
}

// Run looks at ready threads, moves the inbox to the queue, delivers deletions
// and the outbox, and serves live readers until ctx ends.
func (e *Engine) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { e.deliver(ctx) })
	wg.Go(func() { e.out.Run(ctx) })
	wg.Go(func() { e.in.Run(ctx) })
	wg.Go(func() { e.bus.Run(ctx) })
	wg.Go(func() { e.Feed.Run(ctx) })
	wg.Go(func() { e.reportWaiting(ctx) })
	defer wg.Wait()
	defer cancel()
	return e.q.Run(ctx, e.o.Workers, e.look)
}

// Connect registers a runner until the returned function is called, and
// looks for what waits for it.
func (e *Engine) Connect(ctx context.Context, rn *dispatch.Runner) (remove func()) {
	remove = e.Runners.Add(rn)
	e.Nudge(ctx)
	e.nudgeDeletions()
	return remove
}

// JobsStored says that jobs were committed to the outbox, so that they are
// sent now.
func (e *Engine) JobsStored(jobs []model.OutboxJob) { e.out.Stored(jobs) }

// ExpectSubmit says that a transaction with a submit is about to be committed.
func (e *Engine) ExpectSubmit() { e.in.Expect() }

// Delete removes a thread, or with tree, the thread and all below it, and
// tells the runtimes.
func (e *Engine) Delete(ctx context.Context, thread string, tree bool) error {
	if err := e.st.Delete(ctx, thread, tree); err != nil {
		return err
	}
	e.nudgeDeletions()
	return nil
}

func (e *Engine) nudgeDeletions() {
	select {
	case e.deletions <- struct{}{}:
	default:
	}
}

// deliver sends deletions to runners when nudged and at every sweep
// interval.
func (e *Engine) deliver(ctx context.Context) {
	t := time.NewTicker(e.o.SweepInterval)
	defer t.Stop()
	for {
		if err := e.sendDeletions(ctx); err != nil && ctx.Err() == nil {
			e.log.Error("engine: delivering deletions", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-e.deletions:
		case <-t.C:
		}
	}
}

// deletionBatch is few enough for a runner's stream to take at once.
const deletionBatch = 16

// sendDeletions sends each deletion that is due to one runner here that
// offers its runtime. One that can't be sent, or that nobody confirms, is
// due again after the redelivery time.
func (e *Engine) sendDeletions(ctx context.Context) error {
	offers := unique(e.Runners.All())
	if len(offers) == 0 {
		return nil
	}
	for {
		asking, cancel := store.Within(ctx)
		due, err := e.st.TakeDeletions(asking, offers, e.o.DeletionRedelivery, deletionBatch)
		cancel()
		if err != nil {
			return err
		}
		sent := 0
		for _, d := range due {
			for _, rn := range e.Runners.For(d.Runtime, "", d.Scope.Tenant()) {
				if rn.Conn.Send(ctx, dispatch.Work{Deleted: &d}) == nil {
					sent++
					break
				}
			}
		}
		if sent < deletionBatch {
			return nil // that was all, or the streams are full
		}
	}
}

// available lists what the connected runners that have a free slot offer.
// Only threads that these can run are worth listing; the rest would be
// looked at and dropped on every sweep.
func (e *Engine) available(ctx context.Context) []store.RuntimeVersion {
	runners := e.Runners.All()
	if len(runners) == 0 {
		return nil
	}
	ids := make([]string, len(runners))
	for i, rn := range runners {
		ids[i] = rn.ID
	}
	// One query for all of them, because this comes before every look. It only
	// says what is worth listing: claimFor counts again, under the runner's lock.
	held, err := e.st.HeldBy(ctx, ids)
	if err != nil {
		return nil
	}
	return unique(slices.DeleteFunc(runners, func(rn *dispatch.Runner) bool { return held[rn.ID] >= rn.MaxTurns }))
}

// unique lists what the runners offer, each once.
func unique(runners []*dispatch.Runner) []store.RuntimeVersion {
	seen := map[store.RuntimeVersion]bool{}
	var out []store.RuntimeVersion
	for _, rn := range runners {
		for _, rv := range rn.Offers() {
			if !seen[rv] {
				seen[rv] = true
				out = append(out, rv)
			}
		}
	}
	return out
}

// Nudge makes the queue look now. It is for moments the store can't see,
// such as a runner connecting.
func (e *Engine) Nudge(ctx context.Context) {
	_ = e.q.Wake(ctx, driver.Wake{})
}

// look is what the queue calls for a thread that may have work. It finds
// a connected runner with a free slot, claims the thread for it and sends
// it the turn. Where no runner is needed or none can be had, the engine
// claims the thread itself to settle it.
func (e *Engine) look(ctx context.Context, w driver.Wake) error {
	if w.Thread == "" {
		return nil
	}
	// Each call has its own time. If they shared one, a slow claim could leave none
	// for what follows it, and the thread would be claimed for nobody.
	p, err := within(ctx, func(ctx context.Context) (store.Peeked, error) { return e.st.Peek(ctx, w.Thread) })
	if errors.Is(err, model.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !p.Ready {
		// A driver may repeat a wake or deliver it late or early. The owner of
		// an idle thread must not hear of it then.
		return nil
	}
	if p.Owner != "" && p.LeaseExpired && !p.Idle {
		// The owner let its lease run out. If it is connected here, its
		// stream is dead or its process is stuck: stop sending it turns,
		// each of which would wait a whole lease and cost an attempt. A
		// runner that is alive dials in again. One that let go of an idle
		// thread ran nothing, so that says nothing about it.
		e.Runners.DropID(p.Owner)
	}
	if p.Idle && !p.LeaseExpired {
		// Its owner holds the thread between turns, and asks for the turn
		// itself. If it is connected elsewhere, or this fails, it hears of
		// the turn with its next heartbeat.
		if rn := e.Runners.ByID(p.Owner); rn != nil {
			_ = rn.Conn.Send(ctx, dispatch.Work{Wake: &dispatch.Wake{Thread: w.Thread}})
		}
		return nil
	}
	if p.Settle && p.Owner != "" && !p.LeaseExpired {
		// A queued turn was cancelled while the owner runs another one. That
		// can take long, and nobody has to wait for it to hear of the cancel.
		// Sweeps list the thread until this is done.
		settling, cancel := store.Within(ctx)
		err := e.Turns.Settle(settling, model.Lease{Thread: w.Thread, Epoch: p.Epoch, Owner: p.Owner})
		cancel()
		if errors.Is(err, model.ErrLeaseLost) {
			return nil
		}
		return err
	}
	for _, rn := range e.Runners.For(p.Runtime, p.RuntimeVersion, p.Tenant) {
		lease, err := e.claimFor(ctx, rn, w.Thread)
		if err != nil {
			return err
		}
		if lease == nil {
			continue
		}
		rt := rn.Runtimes[p.Runtime]
		a, err := e.advance(ctx, *lease, &rt)
		if err != nil {
			if errors.Is(err, model.ErrLeaseLost) {
				return nil
			}
			return err
		}
		if a != nil {
			if err := rn.Conn.Send(ctx, dispatch.Work{Assignment: a}); err != nil {
				// The runner never saw the turn, so it goes back. The runner
				// goes first, or it would be given the turn again.
				e.log.Warn("engine: sending a turn to a runner", "runner", rn.ID, "thread", w.Thread, "err", err)
				e.Runners.Drop(rn)
				if _, err := within(ctx, func(ctx context.Context) (int64, error) { return e.Turns.SaveRefs(ctx, *lease, nil, true, a.Turn.ID) }); err != nil && !errors.Is(err, model.ErrLeaseLost) {
					return err // the lease runs out, and then it is a lost turn
				}
			}
		}
		// More may be ready now.
		e.Nudge(ctx)
		return nil
	}
	if !p.Settle && !p.Owned {
		// It only needs a runner, and none here has room.
		return nil
	}
	// A cancel is waiting, or a runner's lease ran out. Take the thread as
	// this instance: end what must end, and clear the dead owner so the
	// thread is an ordinary ready one again.
	lease, err := e.claim(ctx, w.Thread, e.owner)
	if err != nil || lease == nil {
		return err
	}
	if _, err := e.advance(ctx, *lease, nil); err != nil && !errors.Is(err, model.ErrLeaseLost) {
		return err
	}
	return nil
}

// claimFor claims a thread for a runner if the runner has a free slot.
// Nil means it has none, or the thread is not claimable.
func (e *Engine) claimFor(ctx context.Context, rn *dispatch.Runner, thread string) (*model.Lease, error) {
	rn.Claiming.Lock()
	defer rn.Claiming.Unlock()
	held, err := within(ctx, func(ctx context.Context) (int, error) { return e.st.Held(ctx, rn.ID) })
	if err != nil {
		return nil, err
	}
	if held >= rn.MaxTurns {
		return nil, nil
	}
	return e.claim(ctx, thread, rn.ID)
}

func (e *Engine) claim(ctx context.Context, thread, owner string) (*model.Lease, error) {
	return within(ctx, func(ctx context.Context) (*model.Lease, error) { return e.st.Claim(ctx, thread, owner, e.o.LeaseTTL) })
}

func (e *Engine) advance(ctx context.Context, l model.Lease, rt *turn.Runtime) (*turn.Assignment, error) {
	return within(ctx, func(ctx context.Context) (*turn.Assignment, error) { return e.Turns.Advance(ctx, l, rt) })
}

// within runs one call to the store with the time that it may take.
func within[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := store.Within(ctx)
	defer cancel()
	return call(ctx)
}

// Cancel marks turns as cancelled and tells the runners that run them. For
// one that is connected elsewhere, the bus tells the other instances. If that
// gets lost, it hears of it with its next heartbeat.
func (e *Engine) Cancel(ctx context.Context, target store.CancelTarget) error {
	// With an error, there can be turns that were cancelled all the same.
	running, err := e.st.Cancel(ctx, target)
	for _, r := range running {
		if !e.tellCancelled(ctx, r) {
			e.bus.Publish(bus.Message{Cancel: &bus.Cancel{Runner: r.Owner, Thread: r.Thread, Turn: r.Turn}})
		}
	}
	return err
}
