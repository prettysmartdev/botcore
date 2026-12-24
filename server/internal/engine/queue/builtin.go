// Package queue is the built-in driver.Queue. It keeps nothing of its own:
// the threads table says which threads are ready, so a wake is only a
// nudge to look now, and losing one costs at most a sweep interval.
package queue

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Source lists threads to look at. The store implements it.
type Source interface {
	Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error)
}

// Options configure the built-in queue.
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
	Logger  *slog.Logger
}

// Builtin is the built-in queue.
type Builtin struct {
	src   Source
	opts  Options
	nudge chan struct{}
}

// New builds the queue. It does nothing until Run.
func New(src Source, o Options) *Builtin {
	if o.Sweep <= 0 {
		o.Sweep = time.Second
	}
	if o.PerTenant <= 0 {
		o.PerTenant = 4
	}
	if o.Batch <= 0 {
		o.Batch = 64
	}
	if o.Runtimes == nil {
		o.Runtimes = func(context.Context) []store.RuntimeVersion { return nil }
	}
	if o.Runners == nil {
		o.Runners = func() []string { return nil }
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Builtin{src: src, opts: o, nudge: make(chan struct{}, 1)}
}

// Info describes the driver.
func (q *Builtin) Info() driver.QueueInfo {
	// The store's ready_at is the record, so there is nothing to write in
	// the transaction, and a delay is the store's own.
	return driver.QueueInfo{Name: "builtin", SharesTx: false, Delays: true}
}

// Wake makes Run look now. It never blocks and never fails.
func (q *Builtin) Wake(context.Context, driver.Tx, driver.Wake) error {
	select {
	case q.nudge <- struct{}{}:
	default:
	}
	return nil
}

// Run looks for ready threads when woken and at every sweep interval, and
// calls next for each on at most n goroutines, until ctx ends. A thread
// whose next failed is still ready, so the following look delivers it
// again.
func (q *Builtin) Run(ctx context.Context, n int, next driver.Next) error {
	if n < 1 {
		n = 1
	}
	t := time.NewTicker(q.opts.Sweep)
	defer t.Stop()
	for {
		wakes, err := q.src.Ready(ctx, q.opts.Runtimes(ctx), q.opts.Runners(), q.opts.Batch, q.opts.PerTenant)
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
