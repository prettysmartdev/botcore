// Package engine owns the mechanics of botcore: the turn engine, the
// queue and the dispatcher, and their goroutines. It knows nothing about
// who is calling or over what, and trusts the command layer to have
// checked access.
package engine

import (
	"cmp"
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
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/names"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Options configure an engine. All of them are needed, but for those that say
// otherwise. The settings and config.Tuned have the values.
type Options struct {
	LeaseTTL      time.Duration
	SweepInterval time.Duration
	Workers       int
	MaxAttempts   int
	Tree          model.TreeLimits
	// AskHoldLimit is how long a question may hold a runner whose runtime
	// can't park.
	AskHoldLimit time.Duration
	// DeletionRedelivery is how long a runner has to confirm a deletion
	// before it is sent again.
	DeletionRedelivery time.Duration
	// Queue carries the wakes instead of the built-in queue. The engine sweeps
	// over ready threads besides, whatever the driver does. It can be nil.
	Queue driver.Queue
	// Outbox is where the jobs in the outbox go. Without a target they wait.
	Outbox []outbox.Target
	// OutboxRedelivery is how long an instance has the jobs it took to send.
	OutboxRedelivery time.Duration
	// Carrier takes the place of the NATS server of the bus "nats". It is for
	// tests.
	Carrier bus.Carrier
	// Key is the key of the installation. The bus "nats" needs it: its keys and the
	// certificates of its connections are made from it.
	Key instkey.Key
	// Verify compares the key with the database's check value once more, after this
	// instance has written down that it is alive. It returns false while it can't
	// tell, and an error if the key is another one than the installation's: then the
	// instance must stop, which is the caller's to do. Nil means no check.
	Verify func(context.Context) (bool, error)
	// BusListen is where the bus "nats" takes the connections of other instances,
	// and BusAdvertise where they reach it, if that is another address. Without
	// BusListen it is a free port on this machine alone.
	BusListen, BusAdvertise string
	// BusEncrypt has the messages of the bus sealed also where only the two instances can
	// read a connection, as with "nats".
	BusEncrypt bool
	// Bus names the bus between instances. Empty is the best one that the
	// database has.
	Bus string
	// PollInterval is how often to look for events for live readers without
	// being told.
	PollInterval time.Duration
	// NoRunnerAfter is how long a turn waits before the log says that no runner here
	// serves its runtime.
	NoRunnerAfter time.Duration
	// CatchUps is how many reads of the database for single live readers may run
	// at once, and TenantCatchUps how many of them for one tenant. 0 is a share of
	// what there is.
	CatchUps, TenantCatchUps int
	Tuning                   config.Tuning
	Logger                   *slog.Logger
	// Metrics and Tracer are off if they are nil.
	Metrics *telemetry.Metrics
	Tracer  *telemetry.Tracer
	// Names has the identifiers of tenants and runtimes. They are made if it is nil.
	Names *names.IDs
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

	deletions pace.Nudge // says to look for deletions now
	cancels   pace.Nudge // the same for running turns that were cancelled
	joined    pace.Nudge // says that a runner has connected or left
	turns     *turnLog
	waits     *waiting
	offers    *offers
	outage    *outage
}

// ownerPrefix begins the name under which an instance owns threads.
const ownerPrefix = "botcore/"

// New checks the options and connects the parts. Nothing runs until Run or a call.
// Close has to follow.
func New(st store.Store, o Options) (*Engine, error) {
	if o.Workers < 1 {
		return nil, fmt.Errorf("the number of workers must be at least 1")
	}
	if err := cmp.Or(config.Need("the sweep interval", o.SweepInterval), config.Need("the time until a turn without a runner is logged", o.NoRunnerAfter), config.Need("the deletion redelivery time", o.DeletionRedelivery),
		config.Need("the number of deletions that are sent at once", o.Tuning.DeletionBatch),
		config.Need("the interval of the metrics that come from the database", o.Tuning.MetricsInterval)); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		return nil, errors.New("the engine needs a logger")
	}
	if o.Names == nil {
		o.Names = names.New(st, o.Logger)
	}
	st.SetLease(o.LeaseTTL)
	if o.Metrics != nil || o.Tracer != nil {
		st = &measured{Store: st, metrics: o.Metrics, tracer: o.Tracer}
	}
	outage := newOutage(o.LeaseTTL, nil, o.Logger)
	turns, err := turn.New(st, turn.Options{LeaseTTL: o.LeaseTTL, MaxAttempts: o.MaxAttempts, Tree: o.Tree,
		WaitRetry: o.Tuning.WaitRetry, AskLimit: o.AskHoldLimit, Logger: o.Logger, Tracer: o.Tracer})
	if err != nil {
		return nil, err
	}
	e := &Engine{Turns: turns, Runners: dispatch.NewRegistry(outage.wait), st: st, o: o, log: o.Logger, deletions: pace.NewNudge(), cancels: pace.NewNudge(), joined: pace.NewNudge(),
		turns: newTurnLog(o.Logger), waits: newWaiting(o.NoRunnerAfter), outage: outage}
	id := make([]byte, 6)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	e.owner = ownerPrefix + hex.EncodeToString(id)
	if err := e.newBus(); err != nil {
		return nil, err
	}
	e.Feed, err = feed.New(st, feed.Options{Poll: o.PollInterval, Checkpoint: o.Tuning.FeedCheckpoint, Page: o.Tuning.FeedPage,
		Recent: o.Tuning.FeedRecent, Queue: o.Tuning.FeedQueue, CatchUps: o.CatchUps, TenantCatchUps: o.TenantCatchUps, Logger: o.Logger,
		Listen: e.bus.Want, Tracer: o.Tracer, Metrics: o.Metrics})
	if err != nil {
		return nil, err
	}
	outage.over = func() { e.Nudge(context.Background()) }
	e.offers = newOffers(outage.over)
	e.q, err = queue.New(st, queue.Options{Sweep: o.SweepInterval, Batch: o.Tuning.QueueBatch, PerTenant: o.Tuning.QueuePerTenant,
		Runtimes: e.available, Runners: e.Runners.IDs, Paused: e.offers.paused, Asked: outage.asked, Driver: o.Queue, Logger: o.Logger, Tracer: o.Tracer})
	if err != nil {
		return nil, err
	}
	e.out, err = outbox.New(st, outbox.Options{Targets: o.Outbox, Sweep: o.SweepInterval, Redelivery: o.OutboxRedelivery,
		Batch: o.Tuning.OutboxBatch, Retry: o.Tuning.OutboxRetry, RetryMost: o.Tuning.OutboxRetryMost, Logger: o.Logger,
		Tracer: o.Tracer, Metrics: o.Metrics})
	if err != nil {
		return nil, err
	}
	e.in, err = inbox.New(st, inbox.Options{Idle: min(o.Tuning.InboxIdle, o.SweepInterval), Retry: o.Tuning.InboxRetry, Wait: o.Tuning.SubmitWait,
		Threads: o.Tuning.InboxThreads, Rows: o.Tuning.InboxRows, Workers: o.Tuning.InboxWorkers, Logger: o.Logger,
		Tracer: o.Tracer, Metrics: o.Metrics})
	if err != nil {
		return nil, err
	}
	st.SetAnnouncer(e.committed)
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
	wg.Go(func() { e.others(ctx) })
	wg.Go(func() { e.Feed.Run(ctx) })
	wg.Go(func() { e.reportWaiting(ctx) })
	wg.Go(func() { e.writePresence(ctx) })
	wg.Go(func() { e.sampling(ctx) })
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

// Connected reports whether the bus is as good as it gets for now: it hears the
// other instances, or has found that it can't, and the instance looks at the
// database instead. It is false for a moment after Run has begun.
func (e *Engine) Connected() bool { return e.bus.State() != bus.Starting }

// BusStatus is how the bus stands with the other instances: whether it hears
// them, how many the database lists as alive, and how many of those it hears.
func (e *Engine) BusStatus() bus.Status { return e.bus.Status() }

// Flush tells the other instances what was committed while Run was ending and
// after it. Without it they find it with a poll, a sweep or a heartbeat. No call
// may be open any more.
func (e *Engine) Flush(ctx context.Context) {
	e.in.Settle(ctx)
	e.bus.Flush(ctx)
}

// Close returns when nothing goes on for calls that have ended. The caller closes the
// store after it. No call may be open any more, and Run has to have returned.
func (e *Engine) Close() {
	e.in.Close()
	e.Turns.Close()
	// Last: until here the bus could still send what was committed.
	e.bus.Close()
}

// Connect registers a runner until the returned function is called, and
// looks for what waits for it.
func (e *Engine) Connect(ctx context.Context, rn *dispatch.Runner) (remove func()) {
	leave := e.Runners.Add(rn)
	defer func() {
		if remove == nil {
			leave() // it broke off, and nobody else could
		}
	}()
	e.Nudge(ctx)
	e.nudgeDeletions()
	e.joined.Poke()
	// From then on it can take over what others have lost.
	later := time.AfterFunc(time.Until(rn.Known().Add(e.outage.wait)), e.outage.over)
	return func() {
		later.Stop()
		leave()
		e.joined.Poke()
	}
}

// Submit stores input and returns once it is decided what becomes of it: a turn,
// input for the running one, or a refusal. While its thread is locked it waits,
// without a connection to the database, and if that takes too long, the input is
// withdrawn.
func (e *Engine) Submit(ctx context.Context, thread string, s store.Submission) (store.Submitted, error) {
	return e.in.Submit(ctx, thread, s)
}

// ExpectSubmit says that a transaction with a submit is about to be committed. An
// app commits that one, so the store can't announce it.
func (e *Engine) ExpectSubmit() { e.in.Expect("") }

// Delete removes a thread, or with tree, the thread and all below it. The runtimes
// are told after the commit.
func (e *Engine) Delete(ctx context.Context, thread string, tree bool) error {
	return e.st.Delete(ctx, thread, tree)
}

func (e *Engine) nudgeDeletions() { e.deletions.Poke() }

// deliver sends deletions to runners when nudged and at every sweep
// interval.
func (e *Engine) deliver(ctx context.Context) {
	pace.Poller{Every: e.o.SweepInterval, Nudge: e.deletions, Log: e.log, Doing: "delivering deletions"}.Run(ctx, func(ctx context.Context) (more bool, err error) {
		more, err = e.sendDeletions(ctx)
		if err != nil && ctx.Err() == nil {
			e.log.Error("engine: delivering deletions", "err", err)
		}
		return more, err
	})
}

// sendDeletions sends a batch of the deletions that are due, each to one runner
// here that offers its runtime, and says whether there may be more. One that can't
// be sent, or that nobody confirms, is due again after the redelivery time.
func (e *Engine) sendDeletions(ctx context.Context) (more bool, err error) {
	offers := unique(e.Runners.All())
	if len(offers) == 0 {
		return false, nil
	}
	asking, cancel := store.Within(ctx)
	due, err := e.st.TakeDeletions(asking, offers, e.o.DeletionRedelivery, e.o.Tuning.DeletionBatch)
	cancel()
	if err != nil {
		return false, err
	}
	sent := 0
	for _, d := range due {
		for _, rn := range e.Runners.For(d.Runtime, "", d.Scope.Tenant()) {
			if rn.Conn.Send(ctx, model.Work{Deleted: &d}) == nil {
				sent++
				break
			}
		}
	}
	// With fewer, that was all, or the streams are full.
	return sent == e.o.Tuning.DeletionBatch, nil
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
			e.drop(rn, telemetry.DroppedLease)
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
			_ = rn.Conn.Send(ctx, model.Work{Wake: &model.WorkWake{Thread: w.Thread}})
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
	for _, rn := range e.offers.order(w.Thread, p, e.takers(p, here)) {
		if working.Err() != nil {
			return nil // it has claimed nothing yet
		}
		claiming := e.o.Tracer.Now()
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
			e.offers.goesBack(w.Thread, rn.ID, p, false)
			_, back := within(ctx, func(ctx context.Context) (any, error) { return nil, e.Turns.Withdraw(ctx, *lease) })
			return errors.Join(err, back)
		}
		handed := true
		if of != nil {
			e.offers.made(of)
			err := pace.Caught(e.log, "sending an offer", func() error { return rn.Conn.Send(ctx, model.Work{Offer: of}) },
				"runner", rn.ID, "thread", w.Thread)
			if err != nil {
				e.Turns.Offered(claiming, of, turn.OfferUndelivered)
				if errors.Is(err, pace.ErrCaught) {
					// It says nothing about the runner.
					e.offers.goesBack(w.Thread, rn.ID, p, true)
					handed = false
				} else {
					// The runner never saw the offer, so the thread goes back. The
					// runner goes first, or it would be offered the turn again.
					e.log.WarnContext(telemetry.Resume(ctx, of.Trace), "engine: offering a turn to a runner", "runner", rn.ID, "thread", w.Thread, "err", err)
					e.drop(rn, telemetry.DroppedStream)
				}
				// If this fails, the lease runs out soon.
				if _, err := within(ctx, func(ctx context.Context) (any, error) { return nil, e.Withdraw(ctx, *lease) }); err != nil {
					return err
				}
			} else {
				e.Turns.Offered(claiming, of, turn.OfferClaimed)
			}
		}
		if handed {
			e.offers.handedOver(w.Thread)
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
func (e *Engine) claimFor(ctx context.Context, rn *dispatch.Runner, thread string, p store.Peeked) (l *model.Lease, err error) {
	// It is caught here, so that look treats it as a claim that failed.
	err = pace.Caught(e.log, "claiming a thread", func() error { l, err = e.claimLocked(ctx, rn, thread, p); return err }, "thread", thread)
	return l, err
}

func (e *Engine) claimLocked(ctx context.Context, rn *dispatch.Runner, thread string, p store.Peeked) (*model.Lease, error) {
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

func (e *Engine) offer(ctx context.Context, l model.Lease, rt *model.RuntimeInfo) (of *model.Offer, err error) {
	// It is caught here, so that look gives the thread back.
	err = pace.Caught(e.log, "offering a turn", func() (err error) {
		of, err = within(ctx, func(ctx context.Context) (*model.Offer, error) { return e.Turns.Offer(ctx, l, rt) })
		return err
	}, "thread", l.Thread)
	return of, err
}

// Accept starts a turn for the runner that it was offered to.
func (e *Engine) Accept(ctx context.Context, l model.Lease, turnID string, rt model.RuntimeInfo) (*model.Assignment, *model.Offer, error) {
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
