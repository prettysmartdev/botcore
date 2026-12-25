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
	"github.com/prettysmartdev/botcore/server/internal/data/store"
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
	// Asked hears what became of each look at the store: nil if it answered. It
	// doesn't have to be set.
	Asked func(error)
	// Driver carries the wakes for threads. Without one, the queue does.
	Driver driver.Queue
	Logger *slog.Logger
}

// Builtin is the built-in queue.
type Builtin struct {
	src   Source
	opts  Options
	nudge chan struct{}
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
	return &Builtin{src: src, opts: o, nudge: make(chan struct{}, 1)}, nil
}

// Info implements driver.Queue.
func (q *Builtin) Info() driver.QueueInfo { return driver.QueueInfo{Name: "builtin"} }

// Wake makes Run look now, which never blocks and never fails. With another
// driver, that one gets the wake. One without a thread stays here.
func (q *Builtin) Wake(ctx context.Context, w driver.Wake) error {
	if q.opts.Driver != nil && w.Thread != "" {
		return q.opts.Driver.Wake(ctx, w)
	}
	select {
	case q.nudge <- struct{}{}:
	default:
	}
	return nil
}

// Run looks for ready threads when woken and at every sweep interval, and
// calls next for each on at most n goroutines, until ctx ends. A thread
// whose next failed is still ready, so the following look delivers it
// again. With another driver, both together make at most n calls at once, and it
// is an error if that one stops before ctx ends.
func (q *Builtin) Run(ctx context.Context, n int, next driver.Next) error {
	n = max(n, 1)
	d := q.opts.Driver
	if d == nil {
		return q.sweep(ctx, n, next)
	}
	slots := make(chan struct{}, n)
	limited := func(ctx context.Context, w driver.Wake) error {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-slots }()
		return next(ctx, w)
	}
	running, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { _ = q.sweep(running, n, limited) })
	err := d.Run(running, n, limited)
	if err == nil && ctx.Err() == nil {
		err = errors.New("it returned before it was told to stop")
	}
	if err != nil {
		return fmt.Errorf("queue driver %q: %w", d.Info().Name, err)
	}
	return nil
}

func (q *Builtin) sweep(ctx context.Context, n int, next driver.Next) error {
	t := time.NewTicker(q.opts.Sweep)
	defer t.Stop()
	for {
		asking, cancel := store.Within(ctx)
		wakes, err := q.src.Ready(asking, q.opts.Runtimes(asking), q.opts.Runners(), q.opts.Batch, q.opts.PerTenant)
		cancel()
		if q.opts.Asked != nil {
			q.opts.Asked(err)
		}
		if err != nil && ctx.Err() == nil {
			q.opts.Logger.Error("queue: listing ready threads", "err", err)
		}
		sem := make(chan struct{}, n)
		var wg sync.WaitGroup
		for _, w := range wakes {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				if err := next(ctx, w); err != nil && ctx.Err() == nil {
					q.opts.Logger.Error("queue: looking at a thread", "thread", w.Thread, "err", err)
				}
			}()
		}
		wg.Wait()
		select {
		case <-ctx.Done():
			return nil
		case <-q.nudge:
		case <-t.C:
		}
	}
}
