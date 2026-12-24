// Package inbox puts what apps have submitted in transactions of their own
// into the queue, once those are committed. Nothing tells botcore of such a
// commit: a notification in the app's transaction would make all commits of the
// database wait for each other. So this looks, often, at an index that is
// nearly always empty.
package inbox

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Store is what this package needs of the store.
type Store interface {
	InboxThreads(ctx context.Context, limit int) ([]string, error)
	MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error)
	PurgeInbox(ctx context.Context, age time.Duration) error
}

// Options set how often to look.
type Options struct {
	// Idle is the longest time between two looks. 0 means DefaultIdle.
	Idle time.Duration
	// Retry is how long to wait after an error. 0 means a second.
	Retry  time.Duration
	Logger *slog.Logger
}

// DefaultIdle is about how long a turn waits at most before it is in the queue,
// if nothing else keeps it.
const DefaultIdle = 100 * time.Millisecond

const (
	soonest = time.Millisecond
	threads = 64 // with one look
	rows    = 16 // of a thread, before others get their turn
	workers = 4  // threads at once
	// Refused turns of deleted threads can be read for this long.
	keep  = 7 * 24 * time.Hour
	purge = time.Hour
)

// Inbox moves rows from the inbox to the queue.
type Inbox struct {
	st   Store
	o    Options
	soon chan struct{}
}

// New does nothing until Run.
func New(st Store, o Options) *Inbox {
	if o.Idle <= 0 {
		o.Idle = DefaultIdle
	}
	if o.Retry <= 0 {
		o.Retry = time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Inbox{st: st, o: o, soon: make(chan struct{}, 1)}
}

// Expect says that a transaction with a submit is about to be committed. For a
// while, the looks are closer together.
func (b *Inbox) Expect() {
	select {
	case b.soon <- struct{}{}:
	default:
	}
}

// Run looks until ctx ends.
func (b *Inbox) Run(ctx context.Context) {
	wait := b.o.Idle
	var purged time.Time
	for ctx.Err() == nil {
		if time.Since(purged) >= purge {
			purged = time.Now()
			if err := b.st.PurgeInbox(ctx, keep); err != nil && ctx.Err() == nil {
				b.o.Logger.Error("inbox: forgetting old refusals", "err", err)
			}
		}
		more, err := b.Look(ctx)
		if more && err == nil {
			continue
		}
		pause := wait
		if err != nil {
			if ctx.Err() == nil {
				b.o.Logger.Error("inbox: moving submits to the queue", "err", err)
			}
			pause = max(pause, b.o.Retry)
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-b.soon:
			wait = soonest
		case <-timer.C:
			wait = min(2*wait, b.o.Idle)
		}
		timer.Stop()
	}
}

// Look moves what is there now, and says whether there may be more. After an
// error with one thread it goes on with the others, and returns the first.
func (b *Inbox) Look(ctx context.Context) (more bool, err error) {
	waiting, err := b.st.InboxThreads(ctx, threads)
	if err != nil {
		return false, err
	}
	next := make(chan string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	total := 0
	for range min(workers, len(waiting)) {
		wg.Go(func() {
			for thread := range next {
				moved, e := b.st.MoveInbox(ctx, thread, rows)
				for _, m := range moved {
					if m.Turn.Refused != "" {
						b.o.Logger.Warn("inbox: a submit was refused after its commit", "thread", m.Turn.ThreadID, "turn", m.Turn.ID,
							"code", m.Turn.Refused, "err", m.Turn.Error)
					}
				}
				mu.Lock()
				total += len(moved)
				more = more || len(moved) == rows
				if err == nil {
					err = e
				}
				mu.Unlock()
			}
		})
	}
	for _, thread := range waiting {
		next <- thread
	}
	close(next)
	wg.Wait()
	return more || (len(waiting) == threads && total > 0), err
}
