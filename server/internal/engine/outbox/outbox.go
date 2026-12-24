// Package outbox delivers the jobs that were committed with a step or with
// the end of a turn. It sends each until it is accepted, with the same id
// every time.
//
// Any number of instances may deliver from one store. An instance takes a job
// for the redelivery time before it sends it, so two of them send the same one
// only if the first took longer than that, or died after the job was accepted
// and before that was stored. The id makes such a repeat harmless. A target
// that shares the store's transaction gets no repeats at all.
//
// Queues don't wait for each other, also those of one target. Jobs of one queue
// are sent one after the other, in the order they were stored as far as they
// are accepted the first time: one that failed doesn't hold up the others, and
// one that hangs does so for a quarter of the redelivery time.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Store is what the outbox needs of the store.
type Store interface {
	TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error)
	OutboxDone(ctx context.Context, id string, send func(driver.Tx) error) error
	OutboxRetry(ctx context.Context, id string, wait time.Duration) error
	OutboxReturn(ctx context.Context, e model.OutboxEntry) error
}

// Target is where the jobs of some queues go.
type Target struct {
	Name   string // for the log
	Queues []string
	// SharesTx makes Send a part of the transaction that removes the job from
	// the outbox. Without it, Send gets no transaction.
	SharesTx bool
	// Send returns nil once the job is accepted. It must end with its context.
	// Calls for different queues come at the same time.
	Send func(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error
}

// Options configure the outbox.
type Options struct {
	Targets []Target
	// Sweep is how often to look for jobs without being told of them.
	Sweep time.Duration
	// Redelivery is how long an instance has the jobs that it took, and so how
	// long they wait for another one if it dies. A send may take a quarter of
	// it.
	Redelivery time.Duration
	// Retry is how long a job waits after its first failure. The wait doubles
	// with each further one, up to maxRetry.
	Retry  time.Duration
	Logger *slog.Logger
}

const (
	maxRetry = time.Minute
	batch    = 16
	// storeTimeout is how long the store has to take jobs, or for the last word
	// on one, when the instance is stopping.
	storeTimeout = 5 * time.Second
)

// Outbox delivers jobs.
type Outbox struct {
	st      Store
	o       Options
	nudge   map[string]chan struct{} // one for each queue with a target
	mu      sync.Mutex
	unknown map[string]bool // queues without a target that were logged
}

// New checks the options. Nothing is sent until Run.
func New(st Store, o Options) (*Outbox, error) {
	if o.Sweep <= 0 {
		o.Sweep = time.Second
	}
	if o.Redelivery <= 0 {
		o.Redelivery = time.Minute
	}
	if o.Retry <= 0 {
		o.Retry = time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	b := &Outbox{st: st, o: o, unknown: map[string]bool{}, nudge: map[string]chan struct{}{}}
	owner := map[string]string{}
	for _, t := range o.Targets {
		if t.Send == nil || len(t.Queues) == 0 {
			return nil, fmt.Errorf("the bridge %q needs at least one queue and a way to send", t.Name)
		}
		for _, q := range t.Queues {
			if other, ok := owner[q]; ok || q == "" {
				return nil, fmt.Errorf("the bridge %q can't take the queue %q; it is empty or belongs to %q", t.Name, q, other)
			}
			owner[q] = t.Name
			b.nudge[q] = make(chan struct{}, 1)
		}
	}
	return b, nil
}

// Stored says that jobs were just committed, so that they are sent now and
// not with the next sweep.
func (b *Outbox) Stored(jobs []model.OutboxJob) {
	for _, j := range jobs {
		if nudge := b.nudge[j.Queue]; nudge != nil {
			select {
			case nudge <- struct{}{}:
			default:
			}
			continue
		}
		b.mu.Lock()
		if !b.unknown[j.Queue] {
			b.unknown[j.Queue] = true
			b.o.Logger.Warn("outbox: no bridge here sends to this queue, so its jobs wait for an instance that has one", "queue", j.Queue)
		}
		b.mu.Unlock()
	}
}

// Run delivers until ctx ends.
func (b *Outbox) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, t := range b.o.Targets {
		for _, q := range t.Queues {
			wg.Go(func() { b.run(ctx, t, q) })
		}
	}
	wg.Wait()
}

func (b *Outbox) run(ctx context.Context, t Target, queue string) {
	tick := time.NewTicker(b.o.Sweep)
	defer tick.Stop()
	for {
		for {
			n, err := b.deliver(ctx, t, queue)
			if err != nil && ctx.Err() == nil {
				b.o.Logger.Error("outbox: reading the outbox", "bridge", t.Name, "queue", queue, "err", err)
			}
			if n < batch || ctx.Err() != nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-b.nudge[queue]:
		case <-tick.C:
		}
	}
}

// deliver sends the queue's jobs that are due, up to a batch, and returns how
// many it took.
func (b *Outbox) deliver(ctx context.Context, t Target, queue string) (int, error) {
	took := time.Now()
	jobs, err := b.take(ctx, queue)
	if err != nil {
		return 0, err
	}
	limit := b.o.Redelivery / 4
	for i, e := range jobs {
		if ctx.Err() != nil || time.Since(took)+limit >= b.o.Redelivery {
			// The send might not end before another instance may take the job.
			b.giveBack(ctx, jobs[i:])
			break
		}
		err := b.send(ctx, limit, t, e)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			_ = b.retry(ctx, e.ID, 0)
			continue
		}
		wait := b.wait(e.Attempts)
		b.o.Logger.Warn("outbox: a job was not accepted and is sent again", "bridge", t.Name, "queue", e.Queue, "job", e.ID,
			"attempt", e.Attempts, "again_in", wait, "err", err)
		// If this fails, the job is due again after the redelivery time.
		_ = b.retry(ctx, e.ID, wait)
	}
	return len(jobs), nil
}

// settling is a context for the short writes that say who has a job. They
// finish even if ctx ends meanwhile: one that is broken off can leave a job
// taken by nobody, which then waits for the redelivery time.
func settling(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
}

func (b *Outbox) take(ctx context.Context, queue string) ([]model.OutboxEntry, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	ctx, cancel := settling(ctx)
	defer cancel()
	return b.st.TakeOutbox(ctx, []string{queue}, b.o.Redelivery, batch)
}

func (b *Outbox) retry(ctx context.Context, id string, wait time.Duration) error {
	ctx, cancel := settling(ctx)
	defer cancel()
	return b.st.OutboxRetry(ctx, id, wait)
}

func (b *Outbox) send(ctx context.Context, limit time.Duration, t Target, e model.OutboxEntry) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	job := driver.Job{ID: e.ID, Kind: e.Kind, Data: e.Data}
	if t.SharesTx {
		return b.st.OutboxDone(ctx, e.ID, func(tx driver.Tx) error { return t.Send(ctx, tx, e.Queue, job) })
	}
	if err := t.Send(ctx, nil, e.Queue, job); err != nil {
		return err
	}
	ctx, cancel = settling(ctx)
	defer cancel()
	if err := b.st.OutboxDone(ctx, e.ID, nil); err != nil {
		return errors.Join(errors.New("the job was accepted, and that could not be stored"), err)
	}
	return nil
}

// giveBack gives back jobs that this instance took and won't send, so that the
// next one needn't wait for the redelivery time.
func (b *Outbox) giveBack(ctx context.Context, jobs []model.OutboxEntry) {
	ctx, cancel := settling(ctx)
	defer cancel()
	for _, e := range jobs {
		if b.st.OutboxReturn(ctx, e) != nil {
			return
		}
	}
}

func (b *Outbox) wait(attempts int) time.Duration {
	wait := b.o.Retry
	for i := 1; i < attempts && wait < maxRetry; i++ {
		wait *= 2
	}
	return min(wait, maxRetry)
}
