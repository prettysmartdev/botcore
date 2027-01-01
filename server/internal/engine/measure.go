package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// ---- what the store did ----

// measured is a store that records for telemetry what a runner's transactions did, how
// long they took, and what became of claims and leases. It is only there if metrics or
// traces are on. To tell others what was stored is not its job: see committed.
type measured struct {
	store.Store
	metrics *telemetry.Metrics
	tracer  *telemetry.Tracer
}

// Fenced implements store.Store.
func (s *measured) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.watch(ctx, fn, func(fn func(store.Fenced) error) error { return s.Store.Fenced(ctx, l, fn) })
}

// FencedTree implements store.Store.
func (s *measured) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.watch(ctx, fn, func(fn func(store.Fenced) error) error { return s.Store.FencedTree(ctx, l, fn) })
}

func (s *measured) watch(ctx context.Context, fn func(store.Fenced) error, run func(func(store.Fenced) error) error) error {
	did := new(noted)
	began := s.tracer.Now()
	var watch stopwatch
	if s.metrics != nil {
		watch.asked = time.Now()
	}
	err := run(func(f store.Fenced) error {
		*did = noted{counting: s.metrics != nil} // without a try that was rolled back
		if did.counting {
			watch.began()
		}
		err := fn(watched{f, did})
		did.thread, did.Committed = f.Thread(), f.Changes()
		return err
	})
	if s.metrics != nil {
		s.timed(watch, err)
	}
	if err == nil {
		s.count(did)
		s.trace(ctx, began, did)
	}
	return err
}

// noted is what a transaction did.
type noted struct {
	store.Committed
	thread model.Thread
	was    []turnWas // how each of Turns was

	// What was read of the turns.
	last      model.Turn
	cancelled []model.Turn

	// For the metrics, and only if counting is set.
	counting bool
	children []string // the tenant of each that was spawned
	steps    []stepChange
}

// turnWas is how a turn was before a transaction changed it, and what the
// transaction then said about it in the log.
type turnWas struct {
	turn          string
	status        model.TurnStatus
	attempts      int
	lost          bool // it was running, and its runner has the thread no more
	handedBack    bool // lost, by a runner that stopped and said so
	events, bytes int
}

// stepChange is a step that began, or has its outcome.
type stepChange struct {
	kind    model.StepKind
	effect  model.Effect
	outcome model.StepState // empty if it began
}

// watched is a transaction that notes what is done in it, besides what the store does.
type watched struct {
	store.Fenced
	did *noted
}

func (f watched) Turn(ctx context.Context, id string) (model.Turn, error) {
	t, err := f.Fenced.Turn(ctx, id)
	if err == nil {
		f.did.last = t
	}
	return t, err
}

func (f watched) HeadTurn(ctx context.Context) (*model.Turn, error) {
	t, err := f.Fenced.HeadTurn(ctx)
	if err == nil && t != nil {
		f.did.last = *t
	}
	return t, err
}

func (f watched) CancelledTurns(ctx context.Context) ([]model.Turn, error) {
	ts, err := f.Fenced.CancelledTurns(ctx)
	f.did.cancelled = ts
	return ts, err
}

func (f watched) StartTurn(ctx context.Context, turn, runtimeVersion string, caps model.Capabilities) (store.Start, error) {
	s, err := f.Fenced.StartTurn(ctx, turn, runtimeVersion, caps)
	f.changed(turn, err)
	return s, err
}

func (f watched) ParkTurn(ctx context.Context, turn string) error {
	err := f.Fenced.ParkTurn(ctx, turn)
	f.changed(turn, err)
	return err
}

func (f watched) EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error {
	err := f.Fenced.EndTurn(ctx, turn, status, result, errMsg)
	f.changed(turn, err)
	return err
}

// changed notes how a turn was, for each of store.Committed's Turns. A change is always
// of a turn that was read before.
func (f watched) changed(turn string, err error) {
	if err != nil {
		return
	}
	was := turnWas{turn: turn}
	for _, t := range append([]model.Turn{f.did.last}, f.did.cancelled...) {
		if t.ID == turn {
			was.status, was.attempts = t.Status, t.Attempts
			was.lost = t.Status == model.TurnRunning && t.Epoch != f.Thread().Epoch
			was.handedBack = was.lost && t.Epoch == 0
			break
		}
	}
	f.did.was = append(f.did.was, was)
}

// Append counts the events that go with the last change of a turn.
func (f watched) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	if n := len(f.did.was); n > 0 && f.did.was[n-1].turn == turn {
		was := &f.did.was[n-1]
		was.events += len(events)
		for _, e := range events {
			was.bytes += len(e.Data)
		}
	}
	return f.Fenced.Append(ctx, turn, stepKey, events...)
}

func (f watched) Spawn(ctx context.Context, c store.NewChild) (model.Thread, error) {
	th, err := f.Fenced.Spawn(ctx, c)
	if err == nil && f.did.counting {
		f.did.children = append(f.did.children, th.Scope.Tenant())
	}
	return th, err
}

// PutStep notes each attempt and each outcome.
func (f watched) PutStep(ctx context.Context, s model.Step) error {
	if f.did.counting {
		switch {
		case s.Final():
			f.did.steps = append(f.did.steps, stepChange{s.Kind, s.Effect, s.State})
		case s.Kind == model.KindStep && s.TextEnd == 0:
			// With text, it is the same attempt that goes on. What botcore does itself
			// is stored again while it waits, and has no attempts.
			f.did.steps = append(f.did.steps, stepChange{s.Kind, s.Effect, ""})
		}
	}
	return f.Fenced.PutStep(ctx, s)
}

// count records what a transaction did, after its commit.
func (s *measured) count(did *noted) {
	if s.metrics == nil {
		return
	}
	// The call that did it can be over by now.
	ctx := context.Background()
	for _, tenant := range did.children {
		s.metrics.TurnSubmitted(ctx, tenant, telemetry.OriginChild)
	}
	tenant, runtime := did.thread.Scope.Tenant(), did.thread.Runtime
	for i, c := range did.Turns {
		switch {
		case c.Status == model.TurnRunning:
			s.metrics.TurnStarted(ctx, tenant, runtime)
			if c.Start.First {
				s.metrics.TurnQueued(ctx, tenant, runtime, max(c.Start.StartedAt.Sub(c.Start.QueuedAt), 0))
			}
		case c.Status.Ended() && c.Ran:
			s.metrics.TurnEnded(ctx, tenant, runtime, string(c.Status))
			s.metrics.TurnRan(ctx, tenant, runtime, c.Took)
		case c.Status.Ended():
			// No runner ever had the turn, so its runtime can be a name that a client
			// made up, which no metric may have.
			s.metrics.TurnEnded(ctx, tenant, "", string(c.Status))
		}
		// One that was handed back has lost nothing, unless it can't go on elsewhere.
		if was := did.was[i]; was.lost && c.Status != model.TurnParked && (!was.handedBack || c.Status == model.TurnFailed) {
			outcome := telemetry.LostFailed
			switch c.Status {
			case model.TurnRunning:
				outcome = telemetry.LostTakenOver
			case model.TurnCancelled:
				outcome = telemetry.LostCancelled
			}
			s.metrics.TurnLost(ctx, tenant, runtime, outcome)
		}
	}
	for range did.Steered {
		s.metrics.TurnSubmitted(ctx, tenant, telemetry.OriginSteer)
	}
	for range did.Results {
		// To the parent, which is in the same tenant.
		s.metrics.TurnSubmitted(ctx, tenant, telemetry.OriginResult)
	}
	for _, c := range did.steps {
		if c.outcome == "" {
			s.metrics.StepBegun(ctx, runtime, effects[c.effect])
			continue
		}
		s.metrics.StepEnded(ctx, runtime, string(c.kind), effects[c.effect], string(c.outcome))
	}
}

var effects = map[model.Effect]string{
	model.EffectNone: "none", model.EffectPure: "pure", model.EffectIdempotent: "idempotent", model.EffectOnce: "once",
}

// stopwatch measures a write from the call to the end of its commit.
type stopwatch struct{ asked, first, last time.Time }

func (w *stopwatch) began() {
	w.last = time.Now()
	if w.first.IsZero() {
		w.first = w.last
	}
}

// timed records the write. What failed before it had its threads has only waited, and
// that counts if it was given up for it.
func (s *measured) timed(w stopwatch, err error) {
	ctx := context.Background()
	if errors.Is(err, model.ErrLeaseLost) {
		s.metrics.WriteRefused(ctx)
	}
	switch {
	case !w.first.IsZero():
		s.metrics.LockWait(ctx, w.first.Sub(w.asked))
		s.metrics.Transaction(ctx, time.Since(w.last))
	case errors.Is(err, store.ErrThreadsLocked), errors.Is(err, store.ErrNoConnection), errors.Is(err, store.ErrNoWriteLock):
		s.metrics.LockWait(ctx, time.Since(w.asked))
	}
}

// Claim counts the claims that succeed.
func (s *measured) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	l, err := s.Store.Claim(ctx, thread, owner, ttl)
	if err == nil && l != nil && s.metrics != nil {
		by := telemetry.OwnerRunner
		if strings.HasPrefix(owner, ownerPrefix) {
			by = telemetry.OwnerEngine
		}
		s.metrics.Claimed(ctx, by)
	}
	return l, err
}

// Renew counts what becomes of each lease.
func (s *measured) Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]model.LeaseState, error) {
	states, err := s.Store.Renew(ctx, leases, ttl)
	if err == nil && s.metrics != nil {
		for _, l := range states {
			switch {
			case l.Lost:
				s.metrics.Renewal(ctx, telemetry.LeaseLost)
			case l.NotRenewed:
				s.metrics.Renewal(ctx, telemetry.NotRenewed)
			default:
				s.metrics.Renewal(ctx, telemetry.Renewed)
			}
		}
	}
	return states, err
}

// drop ends the stream of a runner that seems to be gone.
func (e *Engine) drop(rn *dispatch.Runner, reason string) {
	if e.Runners.Drop(rn) {
		e.o.Metrics.RunnerDropped(context.Background(), reason)
	}
}

// ---- what is read now and then ----

const (
	// sampleWithin is how long the database may take for the metrics that come from it.
	sampleWithin = 10 * time.Second
	// samplesOld is for how many times that an answer will do. After that there are
	// no numbers, because old ones look as if all were well.
	samplesOld = 3
)

// samples has the last answers.
type samples struct {
	depths atomic.Pointer[sample[telemetry.Database]]
	held   atomic.Pointer[sample[int]] // threads that the runners here have
}

type sample[T any] struct {
	at    time.Time
	value T
}

func latest[T any](p *atomic.Pointer[sample[T]], every time.Duration) *T {
	s := p.Load()
	if s == nil || time.Since(s.at) > samplesOld*every+sampleWithin {
		return nil
	}
	return &s.value
}

// sampling reads for the metrics until ctx ends. Without metrics it does nothing.
func (e *Engine) sampling(ctx context.Context) {
	if e.o.Metrics == nil {
		return
	}
	every := e.o.Tuning.MetricsInterval
	var s samples
	stop, err := e.o.Metrics.Observe(func() telemetry.Instance {
		on := e.bus.Status()
		i := telemetry.Instance{SlotsInUse: latest(&s.held, every), Listening: on.State == bus.Listening, BusAlive: on.Alive, BusConnected: on.Connected}
		for _, rn := range e.Runners.All() {
			i.Runners++
			i.Slots += rn.MaxTurns
		}
		i.Live, i.Behind = e.Feed.Readers()
		return i
	}, func() *telemetry.Database { return latest(&s.depths, every) })
	if err != nil {
		e.log.Error("engine: metrics that are read can't be had", "err", err)
		return
	}
	defer stop()
	failed := false
	pace.Poller{Every: every, Log: e.log, Doing: "reading what the metrics need"}.Run(ctx, func(ctx context.Context) (bool, error) {
		err := e.sample(ctx, &s)
		if err != nil && ctx.Err() == nil && !failed {
			e.log.Warn("engine: the database could not be asked for the metrics that come from it", "err", err)
		}
		failed = err != nil
		return false, err
	})
}

func (e *Engine) sample(ctx context.Context, s *samples) error {
	ctx, cancel := context.WithTimeout(ctx, sampleWithin)
	defer cancel()
	held, err := e.st.HeldBy(ctx, e.Runners.IDs())
	if err == nil {
		n := 0
		for _, h := range held {
			n += h
		}
		s.held.Store(&sample[int]{time.Now(), n})
	}
	d, more := e.st.Depths(ctx, e.o.Metrics.MostTenants(ctx))
	if more != nil {
		return errors.Join(err, more)
	}
	if more := e.identify(ctx, &d); more != nil {
		return errors.Join(err, more)
	}
	out := telemetry.Database{Inbox: telemetry.Backlog(d.Inbox), Outbox: telemetry.Backlog(d.Outbox), Generation: d.Generation, FeedHeld: d.FeedHeld}
	for _, t := range d.Unfinished {
		out.Unfinished = append(out.Unfinished, telemetry.TenantTurns{Tenant: t.Tenant, Status: string(t.Status), Turns: t.Turns})
	}
	for _, t := range d.Ready {
		out.Ready = append(out.Ready, telemetry.TenantAge{Tenant: t.Tenant, Age: t.Waited})
	}
	for _, l := range d.Runtimes {
		out.Runtimes = append(out.Runtimes, telemetry.RuntimeLoad(l))
	}
	s.depths.Store(&sample[telemetry.Database]{time.Now(), out})
	return err
}

// identify puts the identifiers of tenants and runtimes in the place of their names. Those
// of runtimes come from tokens and runners, so one can be new here: no thread had it yet.
func (e *Engine) identify(ctx context.Context, d *store.Depths) error {
	var tenants, runtimes []string
	for _, t := range d.Unfinished {
		tenants = append(tenants, t.Tenant)
	}
	for _, t := range d.Ready {
		tenants = append(tenants, t.Tenant)
	}
	for _, l := range d.Runtimes {
		runtimes = append(runtimes, l.Runtime)
	}
	// An empty one stands for all that have no entry of their own.
	named := func(all []string) []string { return slices.DeleteFunc(all, func(n string) bool { return n == "" }) }
	t, err := e.o.Names.Load(ctx, model.NameTenant, named(tenants))
	if err != nil {
		return err
	}
	r, err := e.o.Names.Load(ctx, model.NameRuntime, named(runtimes))
	if err != nil {
		return err
	}
	for i := range d.Unfinished {
		d.Unfinished[i].Tenant = t[d.Unfinished[i].Tenant]
	}
	for i := range d.Ready {
		d.Ready[i].Tenant = t[d.Ready[i].Tenant]
	}
	for i := range d.Runtimes {
		d.Runtimes[i].Runtime = r[d.Runtimes[i].Runtime]
	}
	return nil
}
