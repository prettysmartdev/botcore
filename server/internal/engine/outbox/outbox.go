// Package outbox delivers the jobs that were committed with a step or with
// the end of a turn. It sends each until it is accepted, with the same id
// every time.
//
// Any number of instances may deliver from one store. An instance takes a job
// for the redelivery time before it sends it, so two of them send the same one
// only if the first took longer than that, or died after the job was accepted
// and before that was stored. The id makes such a repeat harmless.
//
// Queues don't wait for each other, also those of one target. Jobs of one queue
// are sent one after the other, in the order they were stored as far as they
// are accepted the first time: one that failed doesn't hold up the others, and
// one that hangs does so for a quarter of the redelivery time.
package outbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Store is what the outbox needs of the store.
type Store interface {
	TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error)
	OutboxDone(ctx context.Context, e model.OutboxEntry) error
	OutboxRetry(ctx context.Context, e model.OutboxEntry, wait time.Duration) error
	OutboxReturn(ctx context.Context, e model.OutboxEntry) error
}

// Target is where the jobs of some queues go.
type Target struct {
	Name   string // for the log
	Queues []string
	// Send returns nil once the job is accepted. It must end with its context.
	// Calls for different queues come at the same time.
	Send func(ctx context.Context, queue string, j driver.Job) error
}

// Options configure the outbox. All but Targets are needed.
type Options struct {
	Targets []Target
	// Sweep is how often to look for jobs without being told of them.
	Sweep time.Duration
	// Redelivery is how long an instance has the jobs that it took, and so how
	// long they wait for another one if it dies. A send may take a quarter of
	// it.
	Redelivery time.Duration
	// Batch is how many jobs of a queue are taken at once.
	Batch int
	// Retry is how long a job waits after its first failure. The wait doubles
	// with each further one, up to RetryMost.
	Retry, RetryMost time.Duration
	Logger           *slog.Logger
	// Tracer is off if it is nil.
	Tracer *telemetry.Tracer
	// Metrics is off if it is nil.
	Metrics *telemetry.Metrics
}

// storeTimeout is how long the store has to take jobs, or for the last word on one,
// when the instance is stopping.
const storeTimeout = 5 * time.Second

// together is how far apart the times of refused jobs may be for one look. It keeps
// a whole batch that is refused from causing a look for each job.
const together = 100 * time.Millisecond

// Outbox delivers jobs.
type Outbox struct {
	st      Store
	o       Options
	nudge   map[string]pace.Nudge // one for each queue with a target
	mu      sync.Mutex
	unknown map[string]bool // queues without a target that were logged
}

// New checks the options. Nothing is sent until Run.
func New(st Store, o Options) (*Outbox, error) {
	if err := cmp.Or(config.Need("the sweep interval", o.Sweep), config.Need("the outbox redelivery time", o.Redelivery),
		config.Need("the number of jobs that are taken at once", o.Batch), config.Need("the first retry of a job", o.Retry),
		config.Need("the longest wait of a job", o.RetryMost)); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		return nil, errors.New("the outbox needs a logger")
	}
	b := &Outbox{st: st, o: o, unknown: map[string]bool{}, nudge: map[string]pace.Nudge{}}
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
			b.nudge[q] = pace.NewNudge()
		}
	}
	return b, nil
}

// Stored says that jobs were just committed to these queues, so that they are
// sent now and not with the next sweep.
func (b *Outbox) Stored(queues []string) {
	for _, q := range queues {
		if b.poke(q) {
			continue
		}
		b.mu.Lock()
		if !b.unknown[q] {
			b.unknown[q] = true
			b.o.Logger.Warn("outbox: no bridge here sends to this queue, so its jobs wait for an instance that has one", "queue", q)
		}
		b.mu.Unlock()
	}
}

// poke has the queue looked at now. It reports whether there is a target for it.
func (b *Outbox) poke(queue string) bool {
	nudge, ok := b.nudge[queue]
	if ok {
		nudge.Poke()
	}
	return ok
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
	pace.Poller{Every: b.o.Sweep, Nudge: b.nudge[queue], Log: b.o.Logger, Doing: "delivering the outbox"}.Run(ctx, func(ctx context.Context) (more bool, err error) {
		n, err := b.deliver(ctx, t, queue)
		if err != nil && ctx.Err() == nil {
			b.o.Logger.Error("outbox: reading the outbox", "bridge", t.Name, "queue", queue, "err", err)
		}
		return n >= b.o.Batch, err
	})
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
	var due []time.Time // when each that failed is sent again
	defer func() { b.pokeAt(queue, due) }()
	for i, e := range jobs {
		if ctx.Err() != nil || time.Since(took)+limit >= b.o.Redelivery {
			// The send might not end before another instance may take the job.
			b.giveBack(ctx, jobs[i:])
			break
		}
		sending, span := b.o.Tracer.Background(ctx, telemetry.SpanOutboxSend, telemetry.Attrs{Thread: e.Thread, Turn: e.Turn, Attempt: e.Attempts})
		err := pace.Caught(b.o.Logger, "sending a job", func() error { return b.send(sending, limit, t, e) },
			"bridge", t.Name, "queue", e.Queue, "job", e.ID)
		sent(span, err)
		if err == nil {
			b.o.Metrics.OutboxSent(ctx, telemetry.SendAccepted)
			continue
		}
		if ctx.Err() != nil {
			_ = b.retry(ctx, e, 0)
			continue
		}
		b.o.Metrics.OutboxSent(ctx, telemetry.SendFailed)
		wait := b.wait(e.Attempts)
		b.o.Logger.Warn("outbox: a job was not accepted and is sent again", "bridge", t.Name, "queue", e.Queue, "job", e.ID,
			"attempt", e.Attempts, "again_in", wait, "err", err)
		if b.retry(ctx, e, wait) != nil {
			wait = b.o.Redelivery // it is still taken for that long
		}
		due = append(due, time.Now().Add(wait))
	}
	return len(jobs), nil
}

// pokeAt has the queue looked at when jobs are due, because the next sweep can be much
// later. Those that are due within a moment share a look.
func (b *Outbox) pokeAt(queue string, due []time.Time) {
	slices.SortFunc(due, time.Time.Compare)
	for len(due) > 0 {
		n := 1
		for n < len(due) && due[n].Sub(due[0]) <= together {
			n++
		}
		time.AfterFunc(time.Until(due[n-1]), func() { b.poke(queue) })
		due = due[n:]
	}
}

// sent ends the span of a job.
func sent(span telemetry.Span, err error) {
	a := telemetry.Attrs{Outcome: "accepted"}
	if err != nil {
		a = telemetry.Attrs{Outcome: "again", Error: "not_accepted"}
	}
	span.Set(a)
	span.End()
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
	return b.st.TakeOutbox(ctx, []string{queue}, b.o.Redelivery, b.o.Batch)
}

func (b *Outbox) retry(ctx context.Context, e model.OutboxEntry, wait time.Duration) error {
	ctx, cancel := settling(ctx)
	defer cancel()
	return b.st.OutboxRetry(ctx, e, wait)
}

func (b *Outbox) send(ctx context.Context, limit time.Duration, t Target, e model.OutboxEntry) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	job := driver.Job{ID: e.ID, Kind: e.Kind, Data: e.Data}
	if err := t.Send(ctx, e.Queue, job); err != nil {
		return err
	}
	ctx, cancel = settling(ctx)
	defer cancel()
	if err := b.st.OutboxDone(ctx, e); err != nil {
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

// wait is how long a job waits after so many attempts.
func (b *Outbox) wait(attempts int) time.Duration {
	return pace.Backoff{First: b.o.Retry, Most: b.o.RetryMost}.After(max(attempts, 1))
}
