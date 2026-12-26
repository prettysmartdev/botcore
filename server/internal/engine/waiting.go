package engine

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// waiting notices threads whose runtime no runner here serves. Such a turn
// waits without an error, and a misspelled runtime or a forgotten runner looks
// just like that. It only knows of threads that were woken here, so what waited
// already when the instance started is not among them.
type waiting struct {
	after time.Duration // how long a thread may wait before it is worth a line
	again time.Duration // how often the same runtime is

	mu     sync.Mutex
	since  map[string]time.Time // when a thread was woken
	logged map[served]line
}

// served is what a runner has to offer to run a thread.
type served struct{ runtime, version, tenant string }

// line is when a runtime was logged last, and for which thread.
type line struct {
	at     time.Time
	thread string
}

// waitingOf is how many threads are remembered, and so how many are looked at
// for it in a round. Many that wait for a runtime need one line together.
const waitingOf = 100

func newWaiting(after time.Duration) *waiting {
	return &waiting{after: after, again: time.Minute, since: map[string]time.Time{}, logged: map[served]line{}}
}

// woken notes a thread that has work.
func (w *waiting) woken(thread string) {
	if thread == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.since[thread]; !ok && len(w.since) < waitingOf {
		w.since[thread] = time.Now()
	}
}

func (w *waiting) forget(thread string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.since, thread)
}

// due returns the threads that were woken long enough ago.
func (w *waiting) due() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for thread, since := range w.since {
		if time.Since(since) >= w.after {
			out = append(out, thread)
		}
	}
	return out
}

// tell reports whether a line about s is due, for this thread. One thread stands
// for all that wait for the same. The others are forgotten, so that they don't
// take the room of those that wait for something else.
func (w *waiting) tell(s served, thread string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for k, l := range w.logged {
		if _, still := w.since[l.thread]; !still && time.Since(l.at) >= w.again {
			delete(w.logged, k)
		}
	}
	l, ok := w.logged[s]
	if ok && l.thread != thread {
		if _, still := w.since[l.thread]; still || time.Since(l.at) < w.again {
			delete(w.since, thread)
			return false
		}
	}
	if ok && time.Since(l.at) < w.again {
		return false
	}
	w.logged[s] = line{time.Now(), thread}
	return true
}

// reportWaiting logs what waits for a runner that isn't here, until ctx ends.
func (e *Engine) reportWaiting(ctx context.Context) {
	pace.Poller{Every: max(e.waits.after/5, time.Millisecond), Log: e.log, Doing: "looking for turns that wait for a runner"}.Run(ctx, func(ctx context.Context) (bool, error) {
		for _, thread := range e.waits.due() {
			var p store.Peeked
			err := pace.Caught(e.log, "looking at a thread that waits for a runner", func() (err error) {
				p, err = within(ctx, func(ctx context.Context) (store.Peeked, error) { return e.st.Peek(ctx, thread) })
				return err
			}, "thread", thread)
			if err != nil || !p.Ready || p.Owned && !p.LeaseExpired || len(e.Runners.For(p.Runtime, p.RuntimeVersion, p.Tenant)) > 0 {
				// It runs, or it only waits for a free slot. An error is for
				// others to tell.
				e.waits.forget(thread)
				continue
			}
			if e.waits.tell(served{p.Runtime, p.RuntimeVersion, p.Tenant}, thread) {
				attrs := []any{"runtime", p.Runtime, "tenant", p.Tenant, "thread", thread, "connected", e.connected()}
				if p.RuntimeVersion != "" {
					attrs = append(attrs, "version", p.RuntimeVersion) // the turn began with it
				}
				attrs = append(attrs, "fix", "start a runner that has the runtime, with a token for the tenant, or look whether its name is spelt right")
				e.log.Warn("engine: a turn waits, and no runner that is connected here serves its runtime", attrs...)
			}
		}
		return false, nil
	})
}

// connected lists the runtimes that the runners here offer.
func (e *Engine) connected() []string {
	names := []string{}
	for _, rn := range e.Runners.All() {
		names = slices.AppendSeq(names, maps.Keys(rn.Runtimes))
	}
	slices.Sort(names)
	return slices.Compact(names)
}
