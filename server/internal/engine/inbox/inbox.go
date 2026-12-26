// Package inbox puts what was submitted into the queue. Every submit is a row
// first. One over the API is decided at once unless its thread is locked, and
// then the call waits here, see Submit. One in an app's own transaction is moved
// once that is committed. Nothing tells botcore of such a commit: a notification
// in the app's transaction would make all commits of the database wait for each
// other. So this looks, often, at an index that is nearly always empty.
package inbox

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Store is what this package needs of the store.
type Store interface {
	Submit(ctx context.Context, thread string, s store.Submission) (own store.Submitted, others []store.Submitted, err error)
	Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error)
	Withdraw(ctx context.Context, id string) (bool, error)
	InboxThreads(ctx context.Context, limit int) ([]string, error)
	MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error)
	PurgeInbox(ctx context.Context, app, api time.Duration) error
}

// Options set how often to look, and for how much. All of them are needed.
type Options struct {
	// Idle is the longest time between two looks.
	Idle time.Duration
	// Retry is how long to wait after an error.
	Retry time.Duration
	// Wait is how long a submit waits at most until it is decided.
	Wait time.Duration
	// Threads is how many threads one look takes, and Rows how many rows of each
	// before others get their turn. Workers is how many of the threads are moved side
	// by side. A look has a place for as many of those that couldn't be moved before,
	// so that however many there are, the others don't wait for them.
	Threads, Rows, Workers int
	Logger                 *slog.Logger
	// Metrics is off if it is nil.
	Metrics *telemetry.Metrics
	// Tracer too.
	Tracer *telemetry.Tracer
}

const (
	// soonest is the time between two looks when something was expected just now. It
	// doubles with each look until it is Idle.
	soonest = time.Millisecond
	// A thread that is locked is normal. One that stays locked for this long is
	// logged, and again each time that this has doubled.
	stuckAfter = 2 * time.Second
	// What became of a submit that got no turn of its own can be read for this
	// long. Whoever submitted over the API has had the answer from the call.
	keepApp = 7 * 24 * time.Hour
	keepAPI = time.Hour
	purge   = time.Hour
	// It goes on in the next hour where it stopped.
	purgeTimeout = time.Minute
)

// leftOut is how long a thread that couldn't be moved is left out.
var leftOut = pace.Backoff{First: 50 * time.Millisecond, Most: time.Second}

// Inbox moves rows from the inbox to the queue.
type Inbox struct {
	st   Store
	o    Options
	soon pace.Nudge
	// late are the threads that couldn't be moved. Only Look uses it.
	late map[string]*late

	mu       sync.Mutex
	expected map[string]bool // threads that are not to be left out next time

	waits *waits
}

// late is a thread that couldn't be moved, since the first time in a row.
type late struct {
	thread     string
	since, due time.Time
	times      int // in a row
	wait, log  time.Duration
}

// New checks the options. Nothing is moved until Run or the first Submit.
func New(st Store, o Options) (*Inbox, error) {
	if err := cmp.Or(config.Need("the time between two looks at the inbox", o.Idle), config.Need("the retry of the inbox", o.Retry),
		config.Need("the time that a submit may wait", o.Wait), config.Need("the number of threads of one look", o.Threads),
		config.Need("the number of rows that are moved at once", o.Rows), config.Need("the number of threads that are moved at once", o.Workers)); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		return nil, errors.New("the inbox needs a logger")
	}
	return &Inbox{st: st, o: o, soon: pace.NewNudge(), late: map[string]*late{}, expected: map[string]bool{}, waits: newWaits()}, nil
}

// Expect says that there is or will soon be something to move, such as from a
// transaction with a submit that is about to be committed. For a while, the looks
// are closer together. A thread that is named is tried with the next one, even if
// it was locked a moment ago. An empty name is any thread.
func (b *Inbox) Expect(thread string) {
	if thread != "" {
		b.mu.Lock()
		b.expected[thread] = true
		b.mu.Unlock()
	}
	b.soon.Poke()
}

// Run looks until ctx ends.
func (b *Inbox) Run(ctx context.Context) {
	// This is no pace.Poller, because its looks get further apart.
	idle := pace.Backoff{First: soonest, Most: b.o.Idle}
	looks := math.MaxInt32 // since something was expected, which is long ago
	var purged time.Time
	for ctx.Err() == nil {
		if time.Since(purged) >= purge {
			purged = time.Now()
			purging, cancel := context.WithTimeout(ctx, purgeTimeout)
			err := pace.Caught(b.o.Logger, "forgetting old submits", func() error { return b.st.PurgeInbox(purging, keepApp, keepAPI) })
			cancel()
			if err != nil && ctx.Err() == nil && !errors.Is(err, pace.ErrCaught) {
				b.o.Logger.Error("inbox: forgetting old submits", "err", err)
			}
		}
		var more bool
		err := pace.Caught(b.o.Logger, "looking for submits", func() (err error) { more, err = b.Look(ctx); return err })
		if more && err == nil {
			continue
		}
		pause := idle.After(looks)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, pace.ErrCaught) {
				b.o.Logger.Error("inbox: looking for submits", "err", err)
			}
			pause = max(pause, b.o.Retry)
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-b.soon.C():
			looks = 1
		case <-timer.C:
			looks = min(looks+1, math.MaxInt32)
		}
		timer.Stop()
	}
}

// Look moves what is there now, and says whether there may be more. The error is
// that of looking. A thread that can't be moved is left out for a while, and
// keeps no other back. Its rows stay in their order, because nothing passes the
// first.
func (b *Inbox) Look(ctx context.Context) (more bool, err error) {
	// Those that are left out can be on the list, and leave as many places.
	most := b.o.Threads + len(b.late)
	asking, cancel := store.Within(ctx)
	listed, err := b.st.InboxThreads(asking, most)
	cancel()
	if err != nil {
		return false, err
	}
	waiting := slices.DeleteFunc(slices.Clone(listed), func(thread string) bool { return b.late[thread] != nil })
	due, moreDue := b.due(time.Now())
	next := make(chan string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	total := 0
	results := map[string]result{}
	for range min(b.o.Workers, len(waiting)+len(due)) {
		wg.Go(func() {
			for thread := range next {
				moved, e := b.move(ctx, thread)
				mu.Lock()
				total += moved
				more = more || moved == b.o.Rows
				results[thread] = result{moved, e}
				mu.Unlock()
			}
		})
	}
	for _, thread := range slices.Concat(waiting, due) {
		next <- thread
	}
	close(next)
	wg.Wait()
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	b.leaveOut(results)
	return more || total > 0 && (moreDue || len(listed) == most), nil
}

// move moves rows of a thread, tells the calls that wait for them, and returns how
// many there were.
func (b *Inbox) move(ctx context.Context, thread string) (n int, err error) {
	err = pace.Caught(b.o.Logger, "moving submits to the queue", func() error {
		moved, err := b.moveRows(ctx, thread)
		n = len(moved)
		b.decided(ctx, moved)
		b.locked(ctx, err)
		return err
	}, "thread", thread)
	return n, err
}

// moveRows is the write of move, under its span.
func (b *Inbox) moveRows(ctx context.Context, thread string) (moved []store.Submitted, err error) {
	span := b.moving(ctx, thread)
	err = pace.ErrCaught // what it is if the store panics
	defer func() { b.moved(span, moved, err) }()
	asking, cancel := store.Within(ctx)
	defer cancel()
	return b.st.MoveInbox(asking, thread, b.o.Rows)
}

// due returns the threads that were left out for long enough, the longest first,
// and whether there are more than one look takes.
func (b *Inbox) due(now time.Time) (threads []string, more bool) {
	b.mu.Lock()
	for thread := range b.expected {
		if l := b.late[thread]; l != nil {
			l.due = l.since // before the others
		}
	}
	clear(b.expected)
	b.mu.Unlock()
	var all []*late
	for _, l := range b.late {
		if !l.due.After(now) {
			all = append(all, l)
		}
	}
	slices.SortFunc(all, func(a, b *late) int { return cmp.Or(a.due.Compare(b.due), cmp.Compare(a.thread, b.thread)) })
	for _, l := range all[:min(b.o.Workers, len(all))] {
		threads = append(threads, l.thread)
	}
	return threads, len(all) > b.o.Workers
}

// result is what became of the rows of a thread.
type result struct {
	moved int
	err   error
}

// leaveOut notes which threads failed, and forgets those that didn't.
func (b *Inbox) leaveOut(results map[string]result) {
	now := time.Now()
	var first error
	var which string
	n := 0
	for thread, r := range results {
		if r.err == nil || r.moved > 0 {
			delete(b.late, thread)
		}
		if r.err == nil {
			continue
		}
		l := b.late[thread]
		if l == nil {
			l = &late{thread: thread, since: now, log: stuckAfter}
			b.late[thread] = l
		}
		l.times++
		l.wait = leftOut.After(l.times)
		l.due = now.Add(l.wait)
		if errors.Is(r.err, pace.ErrCaught) {
			continue // the log has it
		}
		if !errors.Is(r.err, store.ErrLocked) {
			n++
			first, which = r.err, thread
			continue
		}
		if stuck := now.Sub(l.since); stuck >= l.log {
			l.log = 2 * stuck
			b.o.Logger.Warn("inbox: submits wait because another transaction has their thread locked",
				"thread", thread, "for", stuck.Round(time.Millisecond))
		}
	}
	if n > 0 {
		// One line, because all threads fail alike when the database is away.
		b.o.Logger.Error("inbox: moving submits to the queue", "err", first, "thread", which, "threads", n)
	}
}
