package runtime

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

const (
	defaultMaxThreads   = 10
	defaultIdleTimeout  = 5 * time.Minute
	defaultPauseTimeout = 30 * time.Second
	minReconnect        = 100 * time.Millisecond
	maxReconnect        = 5 * time.Second
	// quietStop is how long a stop may take before the runner says what it waits for.
	quietStop = 2 * time.Second
)

// errOutOfTime ends what a runner still does for a thread after PauseTimeout.
var errOutOfTime = errors.New("the runner ran out of time to give the thread up")

// Config says what a runner runs and which botcore it works for.
type Config struct {
	// URL is botcore's base URL, such as "http://localhost:8080".
	URL string
	// Handler, instead of URL, is a botcore that runs in this process: what
	// Handler of package github.com/prettysmartdev/botcore/server returns. The
	// runner talks to it in memory. No port is opened and no token is needed.
	Handler http.Handler
	// Token is a runner token.
	Token    string
	Runtimes []Runtime
	// MaxThreads is how many threads the runner holds at once, those between
	// turns included. So it is also the most turns that run at a time. The
	// default is 10. When it holds that many, it gives back the one that has been
	// idle the longest, so with 1 no instance stays open between turns.
	MaxThreads int
	// IdleTimeout is how long the runner holds a thread after its last turn,
	// with the instance open, before it pauses the instance and gives the
	// thread up. The default, for 0, is 5 minutes. Below 0, it gives a thread
	// up as soon as it has no turn to run.
	IdleTimeout time.Duration
	// FinishTimeout is how long running turns may go on after the runner was told to
	// stop, before they are told to stop too. The runner takes no new turns meanwhile
	// and gives its idle threads up at once. The default, 0, tells them at once. A turn
	// that is told to stop goes on from its journal on another runner, or fails if its
	// runtime can't replay. So set this for such a runtime, to longer than a turn takes.
	// Your platform has to wait for FinishTimeout and PauseTimeout together.
	FinishTimeout time.Duration
	// PauseTimeout bounds one Pause and the storing of its refs. The default
	// is 30 seconds. When the runner stops, it waits this long at most, after
	// FinishTimeout, for its running turns to stop and all its instances to pause,
	// together. If your platform kills a process some time after asking it to stop,
	// use less than that.
	PauseTimeout time.Duration
	// RunnerID names this process. It must be new each time a runner starts,
	// so leave it empty for a random one unless something needs to know it.
	RunnerID string
	// HTTPClient is optional, and only for use with URL. It must not have a Timeout, because the runner
	// keeps one request open for as long as it runs.
	HTTPClient *http.Client
	// Logger is optional. The default is slog.Default().
	Logger *slog.Logger
	// TracerProvider makes the runner's spans, and MeterProvider its metrics. Both
	// are optional. The default is the global ones of OpenTelemetry, which record
	// nothing until the program sets others.
	//
	// Each run of a turn is a span "turn", in the trace of whoever submitted the turn,
	// with a span below it for each step. The context that RunTurn gets has the turn's
	// span, and that of a StepFunc the step's. So the spans of a model client that is
	// instrumented are below the step that called it. No input, output or text of an
	// error is in the runner's spans. aspec/devops/operations.md in the repository
	// lists them all.
	//
	// Nothing that a provider does changes what becomes of a turn, and one that panics
	// is as if there were none. But one that sends each span at once holds up the turn,
	// so use one that sends in batches.
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
}

// Run connects to botcore and runs the turns it sends, until ctx ends. It
// reconnects by itself when the connection breaks, and turns that are running
// carry on meanwhile.
//
// When ctx ends, the runner takes no new turns. Those that run have
// Config.FinishTimeout to end by themselves, and are then told to stop. The runner
// pauses its instances, stores their refs and gives its threads up, so that other
// runners can carry on at once. Being stopped like that is no attempt that counts
// against a turn, up to 10 times. Run returns nil when all is done. After
// Config.PauseTimeout it gives up on what is left, whose leases then run out by
// themselves. It does wait for the runtime's own code to return.
//
// To stop when the platform says so:
//
//	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
//	defer stop()
//	err := runtime.Run(ctx, cfg)
//
// Run returns an error if the configuration is wrong, or if botcore refuses the
// runner in a way that trying again won't change.
func Run(ctx context.Context, cfg Config) error {
	r, err := newRunner(cfg)
	if err != nil {
		return err
	}
	return r.run(ctx)
}

// runner is one connection's worth of turns. All state is in here and ends
// with run.
type runner struct {
	conn     *wire.Conn
	log      *slog.Logger
	hello    wire.Hello
	runtimes map[string]Runtime

	idleTimeout, finishTimeout, pauseTimeout time.Duration

	// turns is what turns run under. It ends FinishTimeout after the context of Run.
	turns context.Context
	// grace outlives the context of Run, for giving the threads up.
	grace context.Context
	wg    sync.WaitGroup
	taken chan struct{} // tells the heartbeat loop that there is a new lease

	mu       sync.Mutex
	held     map[core.ThreadID]*hold
	deleting map[int64]string // the deletions being handled, and their last takes
	stopBy   time.Time        // when grace ends. Zero until the runner stops
}

func newRunner(cfg Config) (*runner, error) {
	invalid := func(format string, args ...any) error {
		return &core.Error{Code: core.CodeInvalid, Message: fmt.Sprintf(format, args...)}
	}
	if cfg.URL == "" && cfg.Handler == nil {
		return nil, invalid("the runner needs botcore's URL, or its Handler if it is embedded")
	}
	if cfg.Handler != nil && (cfg.URL != "" || cfg.HTTPClient != nil) {
		return nil, invalid("the runner takes a URL or a Handler, not both")
	}
	if cfg.Handler == nil {
		if err := wire.CheckURL(cfg.URL); err != nil {
			return nil, err
		}
	}
	if len(cfg.Runtimes) == 0 {
		return nil, invalid("the runner has no runtimes")
	}
	if cfg.MaxThreads < 0 {
		return nil, invalid("MaxThreads is negative")
	}
	if cfg.FinishTimeout < 0 {
		return nil, invalid("FinishTimeout is negative")
	}
	if cfg.PauseTimeout < 0 {
		return nil, invalid("PauseTimeout is negative")
	}
	r := &runner{
		conn: wire.New(wire.Options{URL: cfg.URL, Token: cfg.Token, HTTPClient: cfg.HTTPClient, Handler: cfg.Handler,
			TracerProvider: cfg.TracerProvider, MeterProvider: cfg.MeterProvider}),
		log:      cfg.Logger,
		hello:    wire.Hello{RunnerID: cfg.RunnerID, MaxTurns: cfg.MaxThreads},
		runtimes: make(map[string]Runtime, len(cfg.Runtimes)),
		taken:    make(chan struct{}, 1),
		held:     make(map[core.ThreadID]*hold),
		deleting: make(map[int64]string),

		idleTimeout:   cmp.Or(cfg.IdleTimeout, defaultIdleTimeout),
		finishTimeout: cfg.FinishTimeout,
		pauseTimeout:  cmp.Or(cfg.PauseTimeout, defaultPauseTimeout),
	}
	if r.hello.MaxTurns == 0 {
		r.hello.MaxTurns = defaultMaxThreads
	}
	if r.hello.RunnerID == "" {
		r.hello.RunnerID = rand.Text()
	}
	if r.log == nil {
		r.log = slog.Default()
	}
	r.log = r.log.With("runner", r.hello.RunnerID)
	for _, rt := range cfg.Runtimes {
		name := rt.Name()
		if _, dup := r.runtimes[name]; dup || name == "" {
			return nil, invalid("runtime name %q is empty or used twice", name)
		}
		r.runtimes[name] = rt
		c := rt.Capabilities()
		info := wire.RuntimeInfo{Name: name, Replay: c.Replay, Steer: c.Steer, Park: c.Park}
		if v, ok := rt.(interface{ Version() string }); ok {
			info.Version = v.Version()
		}
		r.hello.Runtimes = append(r.hello.Runtimes, info)
	}
	return r, nil
}

func (r *runner) run(ctx context.Context) error {
	// The program may have started the runner in a span of its own, which none of
	// the runner's work belongs to.
	ctx, stop := context.WithCancel(wire.Untraced(ctx))
	grace, endGrace := context.WithCancelCause(context.WithoutCancel(ctx))
	r.grace = grace
	turns, stopTurns := context.WithCancelCause(context.WithoutCancel(ctx))
	r.turns = turns
	// late ends the time that turns have to finish.
	late := time.AfterFunc(time.Hour, func() { stopTurns(context.Canceled) })
	late.Stop()
	context.AfterFunc(ctx, func() {
		if cause := context.Cause(ctx); r.finishTimeout == 0 || errors.Is(cause, wire.ErrCrashed) {
			stopTurns(cause)
			return
		}
		late.Reset(r.finishTimeout)
	})
	var beating sync.WaitGroup
	beating.Go(func() { r.heartbeats(grace) })
	tel := r.conn.Telemetry()
	tel.ThreadsMax(r.hello.MaxTurns)
	defer tel.ThreadsMax(-r.hello.MaxTurns)
	defer func() {
		stop()
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.wg.Wait()
		}()
		select {
		case <-done:
		case <-turns.Done():
		}
		r.mu.Lock()
		r.stopBy = time.Now().Add(r.pauseTimeout)
		r.mu.Unlock()
		limit := time.AfterFunc(r.pauseTimeout, func() { endGrace(errOutOfTime) })
		// Without botcore that can take all of the time, and looks as if it hung.
		patience := time.AfterFunc(quietStop, func() {
			r.mu.Lock()
			n := len(r.held)
			r.mu.Unlock()
			r.log.Info("still stopping: waiting until the turns have stopped and botcore has the threads back", "threads", n, "at_most", r.pauseTimeout)
		})
		<-done
		patience.Stop()
		limit.Stop()
		late.Stop()
		stopTurns(nil)
		// The leases are renewed until the last thread is given up.
		endGrace(nil)
		beating.Wait()
	}()

	names := make([]string, len(r.hello.Runtimes))
	for i, info := range r.hello.Runtimes {
		names[i] = info.Name
	}
	for try := 0; ; try++ {
		opened := false
		err := r.conn.Work(ctx, r.hello, wire.Notices{
			Opened: func() {
				try, opened = 0, true
				r.log.Info("connected to botcore", "runtimes", names)
			},
			Offer:   func(o wire.Offer) { r.offered(ctx, o) },
			Cancel:  r.cancelled,
			Wake:    r.woken,
			Deleted: func(d wire.Deletion) { r.deleted(ctx, d) },
		})
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, core.ErrDenied) || errors.Is(err, core.ErrUnsupportedVersion) || errors.Is(err, core.ErrInvalid) {
			stopTurns(context.Canceled) // it would refuse what they store too
			return fmt.Errorf("botcore refused the runner: %w", err)
		}
		if opened {
			tel.Reconnect()
		}
		r.log.Warn("connection to botcore broke, reconnecting", "error", err)
		if wire.Sleep(ctx, wire.Backoff(try, minReconnect, maxReconnect)) != nil {
			return nil
		}
	}
}

// offered takes on a thread that a turn was offered of, and starts running its
// turns.
func (r *runner) offered(ctx context.Context, o wire.Offer) {
	log := r.log.With("thread", o.Lease.Thread, "epoch", o.Lease.Epoch)
	if o.TTL <= 0 {
		log.Error("ignored an offer without a lease length")
		return
	}
	r.mu.Lock()
	old := r.held[o.Lease.Thread]
	if old != nil && old.lease.Epoch >= o.Lease.Epoch {
		r.mu.Unlock()
		log.Warn("ignored an offer that is not newer than the lease held")
		return
	}
	h := newHold(ctx, r.turns, r.grace, r.conn, o, log)
	h.rush = r.margin()
	if old != nil {
		// A newer epoch means that the older one is over.
		old.lose(core.ErrLeaseLost)
		h.before = old.closed
	}
	for _, info := range r.hello.Runtimes {
		if info.Name == o.Runtime {
			h.runtime = info
		}
	}
	r.held[o.Lease.Thread] = h
	r.mu.Unlock()
	r.conn.Telemetry().ThreadsHeld(1)

	select {
	case r.taken <- struct{}{}:
	default:
	}
	r.makeRoom()
	r.wg.Go(func() {
		defer r.drop(h)
		r.serve(h, o)
	})
}

// margin is what is kept of PauseTimeout for what must still be stored at the end.
func (r *runner) margin() time.Duration { return min(5*time.Second, r.pauseTimeout/5) }

func (r *runner) drop(h *hold) {
	h.release()
	r.conn.Telemetry().ThreadsHeld(-1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held[h.lease.Thread] == h {
		delete(r.held, h.lease.Thread)
	}
	close(h.closed)
}

// serve runs a thread's turns, one after the other, and keeps the instance open
// between them, until the thread is given up or lost.
func (r *runner) serve(h *hold, o wire.Offer) {
	var s Session
	defer func() {
		if s != nil {
			r.close(h, s)
		}
	}()
	for {
		a, next, back, stay := r.accept(h, o)
		if a != nil {
			s, next, back, stay = r.turn(h, s, *a)
		}
		if stay && next == nil && s != nil {
			next = r.idle(h)
		}
		if next == nil {
			r.giveUp(h, s, back)
			return
		}
		o = *next
	}
}

// handBack is a turn that goes back with its thread, because the runner stops.
type handBack struct {
	// unstarted is one that botcore may have started and that never began here.
	unstarted core.TurnID
	// stopped is one that ran here until the runner told it to stop.
	stopped core.TurnID
}

// accept tells botcore that the turn is about to run here, and returns it. If the
// turn is not to be run any more, it returns what botcore offers instead, if
// anything, and whether the thread can stay here without a turn. back has the turn
// if botcore may have started it although it won't run here.
//
// Until botcore answers, nothing of the turn runs here. So this goes on for as
// long as botcore doesn't say that the thread is lost.
func (r *runner) accept(h *hold, o wire.Offer) (a *wire.Assignment, next *wire.Offer, back handBack, stay bool) {
	if h.taking.Err() != nil {
		return nil, nil, back, false // the runner is stopping, so another one can have it
	}
	if h.runtime.Name == "" {
		h.log.Error("ignored an offer of a turn for a runtime that this runner doesn't have, giving the thread back", "turn", o.Turn, "runtime", o.Runtime)
		return nil, nil, back, false
	}
	h.unrely()
	h.setAccepting(o.Turn)
	a, next, sent, err := h.calls.AcceptTurn(h.taking, o.Turn, h.runtime)
	switch {
	case errors.Is(err, core.ErrLeaseLost):
		h.log.Info("the offered turn is not this runner's any more", "turn", o.Turn)
		h.lose(core.ErrLeaseLost)
		return nil, nil, back, false
	case err != nil:
		if h.taking.Err() == nil {
			h.log.Error("botcore refused to start the turn that it offered, letting go of the thread", "turn", o.Turn, "error", err)
		}
		return nil, nil, handBack{unstarted: o.Turn}, false
	case a == nil:
		return nil, next, back, true
	}
	if a.TTL > 0 { // otherwise the length it had has to do
		h.calls = r.conn.Held(h.lease, a.TTL)
	}
	h.accepted(a.TTL, sent)
	return a, nil, back, false
}

// turn runs one turn, on s or on a new instance if s is nil. It returns the
// instance, the next turn if botcore offered one, and whether the thread can
// stay here without one. back has this turn if it ends here only because the runner
// stops.
func (r *runner) turn(h *hold, s Session, a wire.Assignment) (_ Session, next *wire.Offer, back handBack, stay bool) {
	t := newTurn(h, r.conn.Telemetry(), a)
	defer t.finish()
	unbegun := func() {
		if h.taking.Err() != nil { // no turn begins any more, although others may go on
			t.cancel(context.Cause(h.taking))
		}
	}
	unbegun()
	err := context.Cause(t.ctx) // a cancel can come before the turn does
	if err == nil && s == nil {
		s, err = r.open(h, t, a)
		unbegun()
	}
	if err == nil && t.ctx.Err() != nil {
		err = context.Cause(t.ctx)
	}
	back.unstarted = a.Turn.ID
	if err == nil {
		back.unstarted = ""
		err = guard(h.log, func() error { return s.RunTurn(t.ctx, t) })
	}
	// From here on nothing runs. A result can still be stored after the lease has
	// run out, as long as nobody else has the thread, and only botcore knows that.
	h.unrely()
	end := t.conclude(err)
	if t.dropped {
		r.handBack(h, s)
		return nil, nil, handBack{}, false
	}
	if end == nil {
		if t.status == wire.StatusStopped && back.unstarted == "" {
			back.stopped = a.Turn.ID
		}
		return s, nil, back, false
	}
	next, err = r.end(t.span.In(h.owned), h, end)
	t.unconfirmed(err)
	switch {
	case err == nil:
		if end.Status == wire.TurnFailed {
			t.status = wire.StatusFailed
			if t.failure == nil {
				t.failure = core.ErrInvalid // it was done, and botcore refused the result
			}
		}
		return s, next, back, true
	case errors.Is(err, core.ErrLeaseLost):
		t.log.Warn("the thread was lost before the turn's end was stored")
		h.lose(core.ErrLeaseLost)
	case h.owned.Err() != nil:
		// The thread is not released: a call that is still on its way can store
		// the end until somebody else has the thread.
		t.log.Error("the turn's end is not stored, because the runner has to stop and botcore didn't answer", "error", err)
	default:
		t.log.Error("botcore refused the turn's end, so it is not stored. Letting go of the thread", "error", err)
	}
	return s, nil, back, false
}

// idle waits until the thread has a turn to run, and returns its offer. It
// returns nil if the thread should be given up instead, or is lost.
func (r *runner) idle(h *hold) *wire.Offer {
	if r.idleTimeout < 0 {
		return nil
	}
	h.rely()
	since := time.Now()
	timeout := time.NewTimer(r.idleTimeout)
	defer timeout.Stop()
	var again <-chan time.Time
	failures := 0
	for {
		h.rest(since)
		r.makeRoom()
		select {
		case <-h.taking.Done():
			return nil
		case <-h.leave:
			h.log.Debug("the runner is full, giving the idle thread back")
			return nil
		case <-timeout.C:
			return nil
		case <-h.wake:
		case <-again:
		}
		if !h.resume() {
			return nil
		}
		next, err := h.calls.NextTurn(h.taking, h.runtime)
		again = nil
		switch {
		case next != nil:
			return next
		case errors.Is(err, core.ErrLeaseLost):
			h.lose(core.ErrLeaseLost)
			return nil
		case err != nil && h.taking.Err() == nil:
			h.log.Warn("asking for the next turn failed", "error", err)
			again = time.After(wire.Backoff(failures, minReconnect, maxReconnect))
			failures++
		default:
			failures = 0
		}
	}
}

// handBack closes the instance, if there is one, and gives a thread up whose turn has to
// run again. The turn's attempt counts, or one that breaks each time would never end.
// There is no pause: the thread may be somebody else's by now, and botcore can't refuse
// what a pause does. If botcore isn't told, the lease has to run out.
func (r *runner) handBack(h *hold, s Session) {
	h.handedBack() // from now on, a Close that never returns doesn't hold the thread
	if s != nil {
		r.close(h, s)
	}
	r.release(h, wire.Save{Release: true})
}

// giveUp pauses the instance, if there is one, and hands the thread back with
// the refs, and with a turn that never began or was told to stop, if there is one. It
// does nothing if the thread is not this runner's any more.
func (r *runner) giveUp(h *hold, s Session, back handBack) {
	if !h.depart() {
		return
	}
	until := time.Now().Add(r.pauseTimeout)
	r.mu.Lock()
	if !r.stopBy.IsZero() && r.stopBy.Before(until) {
		until = r.stopBy
	}
	r.mu.Unlock()
	// Without this, a Pause that never returns would hold the thread forever.
	limit := time.AfterFunc(time.Until(until), func() { h.lose(errOutOfTime) })
	defer limit.Stop()

	// The rest of the time is for storing the refs.
	h.rely()
	refs := r.pause(h, s, until.Add(-r.margin()))
	if h.owned.Err() != nil {
		h.log.Warn("the thread was lost before it could be given up", "error", context.Cause(h.owned))
		return
	}
	h.unrely()
	h.handedBack()
	if back.unstarted != "" {
		h.log.Info("handing back a turn that never began", "turn", back.unstarted)
	}
	r.release(h, wire.Save{Refs: refs, Release: true, Unstarted: back.unstarted, Stopped: back.stopped})
}

func (r *runner) release(h *hold, save wire.Save) {
	err := h.calls.SaveRefs(h.owned, save)
	if errors.Is(err, core.ErrInvalid) && len(save.Refs) > 0 {
		h.log.Error("botcore refused the refs from Pause, giving the thread up without them", "error", err)
		save.Refs = nil
		err = h.calls.SaveRefs(h.owned, save)
	}
	switch {
	case errors.Is(err, core.ErrLeaseLost):
		// It was lost before, or an earlier try got through.
		h.log.Info("the thread was given up or taken already")
	case err != nil:
		h.log.Warn("giving the thread up failed, its lease has to run out", "error", err)
	}
}

// pause returns the refs of a paused instance, or nil if it can't be paused.
func (r *runner) pause(h *hold, s Session, until time.Time) (refs map[string]string) {
	p, ok := s.(Pauser)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithDeadline(h.owned, until)
	defer cancel()
	err := ctx.Err()
	if err == nil {
		err = guard(h.log, func() (err error) {
			refs, err = p.Pause(ctx)
			return err
		})
	}
	if err != nil {
		h.log.Warn("pausing the instance failed, so its refs stay as they were", "error", err)
		return nil
	}
	return refs
}

func (r *runner) close(h *hold, s Session) {
	if err := guard(h.log, s.Close); err != nil {
		h.log.Warn("closing the instance failed", "error", err)
	}
}

func toThread(id core.ThreadID, scope core.Scope, from map[string]wire.Ref) Thread {
	refs := make(map[string]Ref, len(from))
	for k, ref := range from {
		refs[k] = Ref(ref)
	}
	return Thread{ID: id, Scope: scope, Refs: refs}
}

func (r *runner) open(h *hold, t *turn, a wire.Assignment) (Session, error) {
	rt := r.runtimes[a.Thread.Runtime]
	if rt == nil {
		return nil, fmt.Errorf("this runner has no runtime %q", a.Thread.Runtime)
	}
	r.awaitClosed(t.ctx, h.before, h.log)

	// The instance outlives the turn and, for its Pause, the runner's own
	// context. But the turn's end also ends an Open that is still going on.
	ctx, cancel := context.WithCancelCause(h.owned)
	settle := context.AfterFunc(t.ctx, func() { cancel(context.Cause(t.ctx)) })
	th := toThread(a.Thread.ID, a.Thread.Scope, a.Thread.Refs)
	th.LastSeq, th.Epoch, th.LeaseTTL = a.Thread.LastSeq, a.Lease.Epoch, a.TTL
	var s Session
	err := guard(h.log, func() (err error) {
		s, err = rt.Open(ctx, th)
		return err
	})
	if err == nil && s == nil {
		err = errors.New("the runtime returned no session")
	}
	if !settle() && err == nil {
		// The context it was opened with is over, so it is of no use.
		r.close(h, s)
		return nil, context.Cause(t.ctx)
	}
	if err != nil {
		cancel(err)
		return nil, fmt.Errorf("opening the instance: %w", err)
	}
	return s, nil
}

// awaitClosed waits for an earlier instance of the same thread to close, so that
// a runtime doesn't have two at once here. An instance that never closes doesn't
// block the thread for good.
func (r *runner) awaitClosed(ctx context.Context, closed <-chan struct{}, log *slog.Logger) {
	if closed == nil {
		return
	}
	limit := time.NewTimer(r.pauseTimeout)
	defer limit.Stop()
	select {
	case <-closed:
	case <-ctx.Done():
	case <-limit.C:
		log.Warn("an earlier instance of the thread is still not closed, carrying on without waiting")
	}
}

// deleted handles the notice that a thread was deleted.
func (r *runner) deleted(ctx context.Context, d wire.Deletion) {
	log := r.log.With("thread", d.Thread, "runtime", d.Runtime)
	var closed <-chan struct{}
	if h := r.holding(d.Thread); h != nil {
		h.lose(core.ErrLeaseLost)
		closed = h.closed
	}
	rt := r.runtimes[d.Runtime]
	if rt == nil {
		log.Error("ignored the notice of a deleted thread, whose runtime this runner doesn't have")
		return
	}
	// botcore sends the notice again if it hears nothing for a while, and then
	// it wants the last one confirmed.
	r.mu.Lock()
	_, again := r.deleting[d.ID]
	r.deleting[d.ID] = d.Take
	r.mu.Unlock()
	if again {
		return
	}
	r.wg.Go(func() {
		defer func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			delete(r.deleting, d.ID)
		}()
		r.awaitClosed(ctx, closed, log)
		if del, ok := rt.(Deleter); ok {
			err := ctx.Err()
			if err == nil {
				err = guard(log, func() error { return del.Deleted(ctx, toThread(d.Thread, d.Scope, d.Refs)) })
			}
			if err != nil {
				log.Warn("cleaning up after a deleted thread failed, botcore will ask again", "error", err)
				return
			}
		}
		for take, confirmed := "", false; ; {
			r.mu.Lock()
			last := r.deleting[d.ID]
			if confirmed && last == take {
				delete(r.deleting, d.ID) // now, so that no notice comes in between
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
			take, confirmed = last, true
			if err := r.conn.DeletionDone(r.grace, r.hello.RunnerID, d.ID, take); err != nil {
				log.Warn("confirming a deletion failed, botcore will ask again", "error", err)
				return
			}
		}
	})
}

// end stores the end of a turn. That can take as long as botcore is away. If
// botcore refuses it and stores a failure instead, that is what end is then.
func (r *runner) end(ctx context.Context, h *hold, end *wire.End) (*wire.Offer, error) {
	next, err := h.calls.EndTurn(ctx, *end)
	if errors.Is(err, core.ErrInvalid) && end.Status != wire.TurnCancelled {
		// botcore won't store this result, one of the jobs or the error, for example
		// because of a zero character or its size. The turn can still end, with the
		// reason. Otherwise it would run again, only to end the same way.
		why := end.Error
		if end.Status == wire.TurnDone {
			why = "storing the turn's result: " + err.Error()
		}
		*end = wire.End{Turn: end.Turn, Status: wire.TurnFailed, Error: wire.ShortError(why)}
		next, err = h.calls.EndTurn(ctx, *end)
	}
	return next, err
}

// guard calls fn, which is the runtime's code, and turns a panic into an error, so
// that one turn can't take down the others.
func guard(log *slog.Logger, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			log.Error("panic in the runtime", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	if err = fn(); err != nil {
		// The methods of the error are the runtime's code too, and break on a nil
		// pointer, for example. Whoever gets it calls them without a guard.
		_ = err.Error()
		_ = errors.Is(err, core.ErrParked)
		_ = wire.IsTransport(err)
	}
	return err
}

// encode is json.Marshal for a value of the runtime's, whose methods can panic.
func encode(log *slog.Logger, v any) (raw json.RawMessage, err error) {
	err = guard(log, func() (err error) {
		raw, err = json.Marshal(v)
		return err
	})
	return raw, err
}
