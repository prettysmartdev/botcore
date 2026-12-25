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
	// SubmitWait is how long a submit waits at most for a locked thread. 0 means the
	// default of package inbox.
	SubmitWait time.Duration
	// Bus names the bus between instances. Empty is the best one that the
	// database has.
	Bus string
	// PollInterval is how often to look for events for live readers without
	// being told. 0 means a second.
	PollInterval time.Duration
	// NoRunnerAfter is how long a turn waits before the log says that no runner here
	// serves its runtime. 0 means 10 seconds.
	NoRunnerAfter time.Duration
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
	cancels   chan struct{} // the same for running turns that were cancelled
	joined    chan struct{} // says that a runner has connected or left
	waits     *waiting
	offers    *offers
	outage    *outage
}

// ownerPrefix begins the name under which an instance owns threads.
const ownerPrefix = "botcore/"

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
	outage := newOutage(o.LeaseTTL, nil, o.Logger)
	told := &announced{Store: st, asked: outage.asked, turns: newTurnLog(o.Logger)}
	st = told
	turns, err := turn.New(st, turn.Options{LeaseTTL: o.LeaseTTL, MaxAttempts: o.MaxAttempts, Tree: o.Tree,
		HoldLimit: o.AskHoldLimit, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	e := &Engine{Turns: turns, Runners: dispatch.NewRegistry(outage.wait), st: st, o: o, log: o.Logger, deletions: make(chan struct{}, 1), cancels: make(chan struct{}, 1), joined: make(chan struct{}, 1), waits: newWaiting(), outage: outage,
		Feed: feed.New(st, feed.Options{Poll: o.PollInterval, CatchUps: o.CatchUps, TenantCatchUps: o.TenantCatchUps, Logger: o.Logger})}
	if o.NoRunnerAfter > 0 {
		e.waits.after = o.NoRunnerAfter
	}
	if e.bus, err = bus.New(o.Bus, st.Notifier(), e.heard, o.Logger); err != nil {
		return nil, err
	}
	told.bus, told.cancelled = e.bus, e.childrenCancelled
	outage.over = func() { e.Nudge(context.Background()) }
	e.offers = newOffers(outage.over)
	id := make([]byte, 6)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	e.owner = ownerPrefix + hex.EncodeToString(id)
	e.q = queue.New(st, queue.Options{Sweep: o.SweepInterval, Runtimes: e.available,
		Runners: e.Runners.IDs, Driver: o.Queue, Logger: o.Logger})
	e.out, err = outbox.New(st, outbox.Options{Targets: o.Outbox, Sweep: o.SweepInterval, Redelivery: o.OutboxRedelivery,
		Retry: o.SweepInterval, Logger: o.Logger})
	if err != nil {
		return nil, err
	}
	e.in = inbox.New(st, inbox.Options{Idle: min(inbox.DefaultIdle, o.SweepInterval), Retry: o.SweepInterval, Wait: o.SubmitWait, Logger: o.Logger,
		Elsewhere: func() { e.bus.Publish(bus.Decided) }, Cancelled: e.tellRunning})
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
	wg.Go(func() { e.watchCancels(ctx) })
	wg.Go(func() { e.out.Run(ctx) })
	wg.Go(func() { e.in.Run(ctx) })
	// Calls that are open go on after this, but nobody moves the inbox any more.
	wg.Go(func() { <-ctx.Done(); e.in.Stop() })
	wg.Go(func() { e.bus.Run(ctx) })
	wg.Go(func() { e.Feed.Run(ctx) })
	wg.Go(func() { e.reportWaiting(ctx) })
	wg.Go(func() { e.writePresence(ctx) })
	wg.Go(func() {
		e.outage.watch(ctx, func(ctx context.Context) error {
			_, err := within(ctx, func(ctx context.Context) (map[string]int, error) { return e.st.HeldBy(ctx, nil) })
			return err
		})
	})
	defer wg.Wait()
	defer cancel()
	return e.q.Run(ctx, e.o.Workers, e.look)
}

// Flush tells the other instances what was committed while Run was ending and
// after it. Without it they find it with a poll, a sweep or a heartbeat. No call
// may be open any more.
func (e *Engine) Flush(ctx context.Context) {
	e.in.Settle(ctx)
	e.bus.Flush(ctx)
}

// Connect registers a runner until the returned function is called, and
// looks for what waits for it.
func (e *Engine) Connect(ctx context.Context, rn *dispatch.Runner) (remove func()) {
	leave := e.Runners.Add(rn)
	e.Nudge(ctx)
	e.nudgeDeletions()
	poke(e.joined)
	// From then on it can take over what others have lost.
	later := time.AfterFunc(time.Until(rn.Known().Add(e.outage.wait)), e.outage.over)
	return func() {
		later.Stop()
		leave()
		poke(e.joined)
	}
}

// JobsStored says that jobs were committed to the outbox, so that they are
// sent now.
func (e *Engine) JobsStored(jobs []model.OutboxJob) { e.out.Stored(jobs) }

// Submit stores input and returns once it is decided what becomes of it: a turn,
// input for the running one, or a refusal. While its thread is locked it waits,
// without a connection to the database, and if that takes too long, the input is
// withdrawn.
func (e *Engine) Submit(ctx context.Context, thread string, s store.Submission) (store.Submitted, error) {
	return e.in.Submit(ctx, thread, s)
}

// ExpectSubmit says that a transaction with a submit is about to be committed.
func (e *Engine) ExpectSubmit() { e.in.Expect("") }

// Delete removes a thread, or with tree, the thread and all below it, and
// tells the runtimes.
func (e *Engine) Delete(ctx context.Context, thread string, tree bool) error {
	if err := e.st.Delete(ctx, thread, tree); err != nil {
		return err
	}
	e.nudgeDeletions()
	return nil
}

func (e *Engine) nudgeDeletions() { poke(e.deletions) }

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
// a connected runner with a free slot, claims the thread for it and offers
// it the turn. Where no runner is needed or none can be had, the engine claims
// the thread itself to settle it, but not one whose turn was lost only a moment
// ago or can still go on.
func (e *Engine) look(ctx context.Context, w driver.Wake) error {
	if w.Thread == "" {
		return nil
	}
	// Each call has its own time. If they shared one, a slow claim could leave none
	// for what follows it, and the thread would be claimed for nobody.
	began := time.Now()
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
	if p.Owned && p.LeaseExpired && !e.outage.settled() {
		// The database was away, or this instance, and maybe for the owner too.
		// If the owner is alive, it is about to store what it has done.
		return nil
	}
	blameless := p.LeaseExpired && e.offers.blameless(w.Thread, p)
	if p.Owner != "" && p.LeaseExpired && !p.Idle && !blameless {
		// The owner let its lease run out. If it is connected here, its
		// stream is dead or its process is stuck: stop sending it turns,
		// each of which would wait for as long as its lease lasts. A
		// runner that is alive dials in again, and is left alone then. One
		// that let go of an idle thread ran nothing, so that says nothing
		// about it.
		if rn := e.Runners.ByID(p.Owner); rn != nil && (!p.Accepted || began.Sub(rn.Connected()) > p.ExpiredFor) {
			e.Runners.Drop(rn)
		}
	}
	if blameless {
		// botcore failed between the claim and the offer.
	} else if runner, again := e.offers.lapsed(w.Thread, p); runner != "" && (p.LeaseExpired || again) {
		// One that gave the thread back once was probably stopping.
		e.log.Warn("engine: a runner did not accept the turn that it was offered, so it is offered again",
			"runner", runner, "thread", w.Thread, "turn", p.Head, "tenant", p.Tenant, "runtime", p.Runtime)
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
	if p.Settle && p.Owner != "" && (!p.LeaseExpired || p.Accepted && !p.Cancelled) {
		// A queued turn was cancelled while the owner runs another one. That
		// can take long, and nobody has to wait for it to hear of the cancel.
		// Sweeps list the thread until this is done. If the owner is lost, its
		// turn is looked at after that.
		settling, cancel := store.Within(ctx)
		err := e.Turns.Settle(settling, model.Lease{Thread: w.Thread, Epoch: p.Epoch, Owner: p.Owner})
		cancel()
		if errors.Is(err, model.ErrLeaseLost) {
			return nil
		}
		return err
	}
	// Once it is claimed, the thread waits for what follows. So a stop of this
	// instance doesn't cut that off.
	working := ctx
	ctx, done := finishing(ctx)
	defer done()
	here := e.Runners.For(p.Runtime, p.RuntimeVersion, p.Tenant)
	for _, rn := range e.offers.order(w.Thread, p.Head, e.takers(p, here)) {
		if working.Err() != nil {
			return nil // it has claimed nothing yet
		}
		lease, err := e.claimFor(ctx, rn, w.Thread, p)
		if err != nil {
			e.offers.failed(w.Thread, rn.ID) // it may be claimed all the same
			return err
		}
		if lease == nil {
			continue
		}
		rt := rn.Runtimes[p.Runtime]
		of, err := e.offer(ctx, *lease, &rt)
		if err != nil {
			if errors.Is(err, model.ErrLeaseLost) {
				return nil
			}
			// The runner knows nothing of it, so the thread goes back. If that
			// fails too, the lease runs out soon, and nobody is to blame.
			e.offers.failed(w.Thread, rn.ID)
			_, back := within(ctx, func(ctx context.Context) (any, error) { return nil, e.Turns.Withdraw(ctx, *lease) })
			return errors.Join(err, back)
		}
		if of != nil {
			e.offers.made(of)
			if err := rn.Conn.Send(ctx, dispatch.Work{Offer: of}); err != nil {
				// The runner never saw the offer, so the thread goes back. The
				// runner goes first, or it would be offered the turn again.
				e.log.Warn("engine: offering a turn to a runner", "runner", rn.ID, "thread", w.Thread, "err", err)
				e.Runners.Drop(rn)
				// If this fails, the lease runs out soon.
				if _, err := within(ctx, func(ctx context.Context) (any, error) { return nil, e.Withdraw(ctx, *lease) }); err != nil {
					return err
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
	if !p.Settle && lost(p) && !e.spent(p) {
		// It needs a runner too. To claim it for none would gain nothing, and
		// it would shut out the one that had it, which may come back with a
		// result.
		if len(here) == 0 {
			e.waits.woken(w.Thread) // the log says so if it goes on
		}
		return nil
	}
	// A cancel is waiting, or the lease of an owner that runs nothing ran out, or
	// a lost turn may not be started once more. Take the thread as this instance:
	// end what must end, and clear the dead owner so the thread is an ordinary
	// ready one again.
	lease, err := e.claim(ctx, w.Thread, e.owner)
	if err != nil || lease == nil {
		return err
	}
	if _, err := e.offer(ctx, *lease, nil); err != nil && !errors.Is(err, model.ErrLeaseLost) {
		return err
	}
	return nil
}

// lost reports whether the thread's turn runs at a runner whose lease ran out.
// That runner may only be cut off, and hold the turn's result.
func lost(p store.Peeked) bool { return p.Accepted && p.LeaseExpired && !p.Cancelled }

// patience is how long a lost turn stays with its runner when to take it away
// gains little. A runner that can't get through for two leases, but whose stream
// stays open, still stores its result.
func (e *Engine) patience() time.Duration { return e.o.LeaseTTL + e.outage.wait }

// spent reports whether the turn is lost and may not be started once more, so
// that all that is left to do is to end it.
func (e *Engine) spent(p store.Peeked) bool {
	return lost(p) && p.Attempts >= e.o.MaxAttempts && p.ExpiredFor >= e.patience()
}

// takers returns those of the runners that may have the thread now. Only a lost
// turn isn't for all of them. If the runners were cut off from botcore together,
// the first that is back must not take the turns of the others, which need a
// moment too. And the owner itself has let its lease run out: if it holds a
// result, it is trying to store that, and an offer would only shut it out.
func (e *Engine) takers(p store.Peeked, runners []*dispatch.Runner) []*dispatch.Runner {
	if !lost(p) {
		return runners
	}
	return slices.DeleteFunc(runners, func(rn *dispatch.Runner) bool {
		return time.Since(rn.Known()) < e.outage.wait || rn.ID == p.Owner && p.ExpiredFor < e.patience()
	})
}

// claimFor claims a thread for a runner if the runner has a free slot, or if the
// thread takes one of its slots already: a turn that it accepted and lost.
// Nil means it has none, or the thread is not claimable.
func (e *Engine) claimFor(ctx context.Context, rn *dispatch.Runner, thread string, p store.Peeked) (*model.Lease, error) {
	rn.Claiming.Lock()
	defer rn.Claiming.Unlock()
	held, err := within(ctx, func(ctx context.Context) (int, error) { return e.st.Held(ctx, rn.ID) })
	if err != nil {
		return nil, err
	}
	if p.Accepted && p.Owner == rn.ID {
		held--
	}
	if held >= rn.MaxTurns {
		return nil, nil
	}
	return e.claim(ctx, thread, rn.ID)
}

// claim takes a thread for a short time. The runner that accepts the turn gets
// a whole lease.
func (e *Engine) claim(ctx context.Context, thread, owner string) (*model.Lease, error) {
	return within(ctx, func(ctx context.Context) (*model.Lease, error) {
		return e.st.Claim(ctx, thread, owner, e.Turns.OfferTTL())
	})
}

func (e *Engine) offer(ctx context.Context, l model.Lease, rt *turn.Runtime) (*turn.Offer, error) {
	return within(ctx, func(ctx context.Context) (*turn.Offer, error) { return e.Turns.Offer(ctx, l, rt) })
}

// Accept starts a turn for the runner that it was offered to.
func (e *Engine) Accept(ctx context.Context, l model.Lease, turnID string, rt turn.Runtime) (*turn.Assignment, *turn.Offer, error) {
	a, next, err := e.Turns.Accept(ctx, l, turnID, rt)
	if err == nil {
		e.offers.accepted(l)
	}
	return a, next, err
}

// Withdraw takes a thread back from a runner whose stream has ended with an offer
// that it may not have got, and has the thread looked at again. If the runner has
// accepted the turn, it keeps the thread.
func (e *Engine) Withdraw(ctx context.Context, l model.Lease) error {
	if !e.offers.withdrawn(l) {
		return nil
	}
	if err := e.Turns.Withdraw(ctx, l); err != nil {
		return err
	}
	e.Nudge(ctx)
	return nil
}

// handOverGrace is how long a hand-over may go on after a stop.
const handOverGrace = 3 * time.Second

// finishing is a context that goes on for a moment after ctx has ended.
func finishing(ctx context.Context) (context.Context, context.CancelFunc) {
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(handOverGrace):
			cancel()
		case <-late.Done():
		}
	})
	return late, func() { stop(); cancel() }
}

// within runs one call to the store with the time that it may take.
func within[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := store.Within(ctx)
	defer cancel()
	return call(ctx)
}
