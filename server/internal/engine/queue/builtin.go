// Package queue is the built-in driver.Queue. It keeps nothing of its own:
// the threads table says which threads are ready, so a wake is only a
// nudge to look now, and losing one costs at most a sweep interval.
//
// It can carry the wakes over another driver besides. It goes on sweeping then,
// and finds the threads whose wake that driver lost.
package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Source lists threads to look at. The store implements it.
type Source interface {
	Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error)
}

// Options configure the built-in queue. All of them are needed, but for those that say
// otherwise.
type Options struct {
	// Sweep is how often to look without being woken.
	Sweep time.Duration
	// PerTenant is how many threads one tenant gets in one look.
	PerTenant int
	// Batch is how many threads one look takes in all.
	Batch int
	// Runtimes says which runtimes this instance can hand work to now.
	Runtimes func(context.Context) []store.RuntimeVersion
	// Runners says which runners are connected to this instance now.
	Runners func() []string
	// Paused is how many ready threads this instance leaves alone for a moment. They are
	// listed too, so each look takes as many more, but at most twice as many in all. It
	// doesn't have to be set.
	Paused func() int
	// Asked hears what became of each look at the store: nil if it answered. It
	// doesn't have to be set.
	Asked func(error)
	// Driver carries the wakes for threads. Without one, the queue does.
	Driver driver.Queue
	Logger *slog.Logger
	// Tracer is off if it is nil.
	Tracer *telemetry.Tracer
}

// Builtin is the built-in queue.
type Builtin struct {
	src   Source
	opts  Options
	nudge pace.Nudge
}

// New checks the options. The queue does nothing until Run.
func New(src Source, o Options) (*Builtin, error) {
	if err := cmp.Or(config.Need("the sweep interval", o.Sweep),
		config.Need("the number of threads of one look", o.Batch),
		config.Need("the number of threads of a tenant in one look", o.PerTenant)); err != nil {
		return nil, err
	}
	if o.Runtimes == nil || o.Runners == nil || o.Logger == nil {
		return nil, errors.New("the queue needs to know the runtimes and the runners that are here, and a logger")
	}
	return &Builtin{src: src, opts: o, nudge: pace.NewNudge()}, nil
}

// Info implements driver.Queue.
func (q *Builtin) Info() driver.QueueInfo { return driver.QueueInfo{Name: "builtin"} }

// Wake makes Run look now, which never blocks and never fails. With another
// driver, that one gets the wake. One without a thread stays here.
func (q *Builtin) Wake(ctx context.Context, w driver.Wake) error {
	if q.opts.Driver != nil && w.Thread != "" {
		return q.opts.Driver.Wake(ctx, w)
	}
	q.nudge.Poke()
	return nil
}

// Run looks for ready threads when woken and at every sweep interval, and
// calls next for each on at most n goroutines, until ctx ends. A thread
// whose next failed is still ready, so the following look delivers it
// again, also if next panicked. With another driver, both together make at most n calls at once, and it
// is an error if that one stops before ctx ends.
func (q *Builtin) Run(ctx context.Context, n int, next driver.Next) error {
	n = max(n, 1)
	look := next
	next = func(ctx context.Context, w driver.Wake) error {
		return pace.Caught(q.opts.Logger, "looking at a thread", func() error { return look(ctx, w) }, "thread", w.Thread)
	}
	d := q.opts.Driver
	if d == nil {
		q.sweep(ctx, n, next)
		return nil
	}
	places := pace.NewPlaces(n)
	limited := func(ctx context.Context, w driver.Wake) error {
		if err := places.Take(ctx); err != nil {
			return err
		}
		defer places.Give()
		return next(ctx, w)
	}
	// Also a driver that returns too early leaves no look behind.
	looks := pace.NewTasks()
	defer looks.Close()
	fromDriver := func(ctx context.Context, w driver.Wake) error {
		err := errors.New("the queue has stopped")
		looks.Do(func() { err = limited(ctx, w) })
		return err
	}
	running, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { q.sweep(running, n, limited) })
	err := d.Run(running, n, fromDriver)
	if err == nil && ctx.Err() == nil {
		err = errors.New("it returned before it was told to stop")
	}
	if err != nil {
		return fmt.Errorf("queue driver %q: %w", d.Info().Name, err)
	}
	return nil
}

func (q *Builtin) sweep(ctx context.Context, n int, next driver.Next) {
	places := pace.NewPlaces(n)
	at := &inHand{threads: map[string]bool{}, nudge: q.nudge}
	var all sync.WaitGroup
	defer all.Wait()
	pace.Poller{Every: q.opts.Sweep, Nudge: q.nudge, Log: q.opts.Logger, Doing: "looking for ready threads"}.Run(ctx, func(ctx context.Context) (bool, error) {
		more := 0
		if q.opts.Paused != nil {
			more = min(q.opts.Paused(), q.opts.Batch)
		}
		_, span := q.opts.Tracer.Background(ctx, telemetry.SpanSweep, telemetry.Attrs{})
		asking, cancel := store.Within(ctx)
		var wakes []driver.Wake
		err := pace.Caught(q.opts.Logger, "listing ready threads", func() (err error) {
			wakes, err = q.src.Ready(asking, q.opts.Runtimes(asking), q.opts.Runners(), q.opts.Batch+more, q.opts.PerTenant+more)
			return err
		})
		cancel()
		// The last can be one without a thread, which asks to look again now, as in Wake.
		// It is nothing that was found.
		last := len(wakes) - 1
		again := last >= 0 && wakes[last].Thread == ""
		if again {
			wakes = wakes[:last]
		}
		span.Set(telemetry.Attrs{Count: len(wakes)})
		failed(span, err)
		if q.opts.Asked != nil {
			q.opts.Asked(err)
		}
		if err != nil && ctx.Err() == nil {
			q.opts.Logger.Error("queue: listing ready threads", "err", err)
		}
		var wg sync.WaitGroup
		for _, w := range wakes {
			if !at.begin(w.Thread) {
				continue
			}
			if places.Take(ctx) != nil {
				at.end(w.Thread)
				break
			}
			wg.Go(func() {
				defer places.Give()
				defer at.end(w.Thread)
				if err := next(ctx, w); err != nil && ctx.Err() == nil {
					q.opts.Logger.Error("queue: looking at a thread", "thread", w.Thread, "err", err)
				}
			})
		}
		// A thread can take long, such as one whose parent another transaction has
		// locked. The others don't wait for it for more than one interval.
		over := make(chan struct{})
		all.Go(func() { wg.Wait(); close(over) })
		limit := time.NewTimer(q.opts.Sweep)
		defer limit.Stop()
		select {
		case <-over:
		case <-limit.C:
		}
		return again, err
	})
}

// inHand are the threads that are being looked at. None is looked at twice at once.
type inHand struct {
	nudge pace.Nudge

	mu      sync.Mutex
	threads map[string]bool // whether it was listed again meanwhile
}

// begin reports false if the thread is in hand already.
func (h *inHand) begin(thread string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.threads[thread]; ok {
		h.threads[thread] = true
		return false
	}
	h.threads[thread] = false
	return true
}

// end has the queue look again if the thread was listed meanwhile: what made it ready
// then may have come too late for whoever had it in hand.
func (h *inHand) end(thread string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.threads[thread] {
		h.nudge.Poke()
	}
	delete(h.threads, thread)
}

// failed ends the span of a look.
func failed(span telemetry.Span, err error) {
	if err != nil {
		span.Fail("unavailable")
	}
	span.End()
}
