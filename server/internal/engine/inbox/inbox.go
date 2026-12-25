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
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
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

// Options set how often to look.
type Options struct {
	// Idle is the longest time between two looks. 0 means DefaultIdle.
	Idle time.Duration
	// Retry is how long to wait after an error. 0 means a second.
	Retry time.Duration
	// Wait is how long a submit waits at most until it is decided. 0 means
	// DefaultWait.
	Wait time.Duration
	// Elsewhere is called when a submit was decided here and its call doesn't wait
	// here, so it may at another instance. Cancelled gets the running turns that a
	// cancelled submit led to. Neither has to be set.
	Elsewhere func()
	Cancelled func(ctx context.Context, running []store.RunningTurn)
	Logger    *slog.Logger
}

// DefaultIdle is about how long a turn waits at most before it is in the queue,
// if nothing else keeps it.
const DefaultIdle = 100 * time.Millisecond

const (
	soonest       = time.Millisecond
	threadsAtOnce = 64 // with one look
	rows          = 16 // of a thread, before others get their turn
	workers       = 4  // that many of the threads side by side
	// A thread that couldn't be moved is left out for a while: from backoff on,
	// twice as long each time, up to maxBackoff. A look has a place for this many
	// of them, so that however many there are, the others don't wait for them.
	backoff    = 50 * time.Millisecond
	maxBackoff = time.Second
	again      = workers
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

// Inbox moves rows from the inbox to the queue.
type Inbox struct {
	st   Store
	o    Options
	soon chan struct{}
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
	wait, log  time.Duration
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
	if o.Wait <= 0 {
		o.Wait = DefaultWait
	}
	return &Inbox{st: st, o: o, soon: make(chan struct{}, 1), late: map[string]*late{}, expected: map[string]bool{}, waits: newWaits()}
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
			purging, cancel := context.WithTimeout(ctx, purgeTimeout)
			err := b.st.PurgeInbox(purging, keepApp, keepAPI)
			cancel()
			if err != nil && ctx.Err() == nil {
				b.o.Logger.Error("inbox: forgetting old submits", "err", err)
			}
		}
		more, err := b.Look(ctx)
		if more && err == nil {
			continue
		}
		pause := wait
		if err != nil {
			if ctx.Err() == nil {
				b.o.Logger.Error("inbox: looking for submits", "err", err)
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

// Look moves what is there now, and says whether there may be more. The error is
// that of looking. A thread that can't be moved is left out for a while, and
// keeps no other back. Its rows stay in their order, because nothing passes the
// first.
func (b *Inbox) Look(ctx context.Context) (more bool, err error) {
	// Those that are left out can be on the list, and leave as many places.
	most := threadsAtOnce + len(b.late)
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
	for range min(workers, len(waiting)+len(due)) {
		wg.Go(func() {
			for thread := range next {
				asking, cancel := store.Within(ctx)
				moved, e := b.st.MoveInbox(asking, thread, rows)
				cancel()
				b.decided(ctx, moved)
				mu.Lock()
				total += len(moved)
				more = more || len(moved) == rows
				results[thread] = result{len(moved), e}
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
	for _, l := range all[:min(again, len(all))] {
		threads = append(threads, l.thread)
	}
	return threads, len(all) > again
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
			l = &late{thread: thread, since: now, wait: backoff, log: stuckAfter}
			b.late[thread] = l
		} else {
			l.wait = min(2*l.wait, maxBackoff)
		}
		l.due = now.Add(l.wait)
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
