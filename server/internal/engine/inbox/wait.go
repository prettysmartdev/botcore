package inbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// What a submit that waited gets if it was not decided. After the first two,
// nothing of it is stored.
var (
	ErrNotInTime = fmt.Errorf("%w: the thread is busy with other writes, so the input was not queued in time and nothing was stored", model.ErrUnavailable)
	ErrStopping  = fmt.Errorf("%w: this botcore is stopping, and the input was not queued", model.ErrUnavailable)
	// ErrUnknown says that the row may still be there, and become a turn.
	ErrUnknown = fmt.Errorf("%w: botcore can't tell whether the input was stored", model.ErrUnavailable)
)

const (
	// withdrawWithin is how long it may take to give up. The call can be over by
	// then, and an instance that stops waits for its calls for 3 seconds.
	withdrawWithin = time.Second

	// How often the database is asked for decisions: pollYoung while a submit
	// waits for less than young, and then pollOld. Never sooner than pollGap after
	// the last time, whoever says that there are some.
	pollYoung = 25 * time.Millisecond
	pollOld   = 250 * time.Millisecond
	young     = 500 * time.Millisecond
	pollGap   = 5 * time.Millisecond
)

// tryAgain is how long a thread that somebody waits for waits for the next try.
var tryAgain = pace.Backoff{First: 5 * time.Millisecond, Most: 250 * time.Millisecond}

// waits are the submits that wait to be decided. They have rows in the inbox, and
// hold no connection. One goroutine asks and tries for all of them, for as long as
// there are any. It isn't part of Run, because calls go on after that has ended.
type waits struct {
	mu    sync.Mutex
	open  map[string]*waiter // by the id of the row
	ended chan struct{}      // closed when the goroutine has; nil if none runs
	poll  pace.Nudge         // says to ask now

	stop     sync.Once
	stopping chan struct{} // closed by Stop
	tasks    *pace.Tasks   // the goroutine
}

type waiter struct {
	id, thread string
	since      time.Time
	told       chan store.Submitted // has room for one
}

func (s *waits) stopped() bool {
	select {
	case <-s.stopping:
		return true
	default:
		return false
	}
}

func newWaits() *waits {
	return &waits{open: map[string]*waiter{}, poll: pace.NewNudge(), stopping: make(chan struct{}), tasks: pace.NewTasks()}
}

// Submit stores input and returns when it is decided. If that takes too long, or
// this instance stops, the input is withdrawn.
func (b *Inbox) Submit(ctx context.Context, thread string, s store.Submission) (store.Submitted, error) {
	began := time.Now()
	s.Stopping = b.waits.stopping
	own, others, err := b.st.Submit(ctx, thread, s)
	b.decided(ctx, others)
	if errors.Is(err, store.ErrNoConnection) && b.waits.stopped() {
		err = ErrStopping
	}
	if err != nil {
		b.refused(ctx, err)
		return store.Submitted{}, err
	}
	if own.Turn.Status != model.TurnPending {
		b.count(ctx, own)
		b.steered(began, own, telemetry.SpanOf(ctx))
		return outcome(own)
	}
	w := &waiter{id: cmp.Or(own.ID, own.Turn.ID), thread: thread, since: time.Now(), told: make(chan store.Submitted, 1)}
	b.enter(w)
	defer b.leave(w)
	timer := time.NewTimer(time.Until(began.Add(store.WaitFor(ctx, began, b.o.Wait))))
	defer timer.Stop()
	select {
	case d := <-w.told:
		return outcome(d)
	case <-timer.C:
		err = ErrNotInTime
	case <-ctx.Done():
		err = ctx.Err()
	case <-b.waits.stopping:
		err = ErrStopping
	}
	return b.giveUp(ctx, w, err)
}

// outcome is a decision as Submit returns it.
func outcome(d store.Submitted) (store.Submitted, error) {
	if d.Refused != nil {
		return store.Submitted{}, d.Refused
	}
	return d, nil
}

// giveUp withdraws the input and returns why, unless it was decided after all.
func (b *Inbox) giveUp(ctx context.Context, w *waiter, why error) (store.Submitted, error) {
	select {
	case d := <-w.told:
		return outcome(d)
	default:
	}
	// The call may be over. Its row has to go all the same, or it would become a
	// turn that nobody knows of.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), withdrawWithin)
	defer cancel()
	gone, err := b.st.Withdraw(ctx, w.id)
	if gone && err == nil {
		if errors.Is(why, ErrNotInTime) {
			b.o.Logger.WarnContext(ctx, "inbox: a submit was withdrawn, because it was not decided in time",
				"thread", w.thread, "after", time.Since(w.since).Round(time.Millisecond), "err", why)
		}
		return store.Submitted{}, why
	}
	var found map[string]store.Submitted
	if err == nil {
		found, err = b.st.Decisions(ctx, []string{w.id})
	}
	if err != nil {
		return store.Submitted{}, fmt.Errorf("%w: %w", ErrUnknown, err)
	}
	d, ok := found[w.id]
	if !ok {
		return store.Submitted{}, ErrUnknown
	}
	return outcome(d)
}

// Stop ends the waiting of all submits, now and later. It is for the end of an
// instance, whose other calls still have a moment.
func (b *Inbox) Stop() { b.waits.stop.Do(func() { close(b.waits.stopping) }) }

// Settle returns once nothing goes on for submits that waited, or when ctx ends.
// Then Close ends the rest. It is for the time after the last call.
func (b *Inbox) Settle(ctx context.Context) {
	b.waits.mu.Lock()
	ended := b.waits.ended
	b.waits.mu.Unlock()
	if ended == nil {
		return
	}
	select {
	case <-ended:
	case <-ctx.Done():
	}
}

// Close ends what goes on for submits that waited, and returns when that is over.
// The caller closes the store after it.
func (b *Inbox) Close() {
	b.Stop()
	b.waits.tasks.Close()
}

// Decided says that another instance has decided submits.
func (b *Inbox) Decided() { b.waits.wake() }

// Waits reports whether a call waits here for a row to be decided.
func (b *Inbox) Waits(id string) bool {
	b.waits.mu.Lock()
	defer b.waits.mu.Unlock()
	return b.waits.open[id] != nil
}

func (s *waits) wake() {
	s.poll.Poke()
}

func (b *Inbox) enter(w *waiter) {
	s := b.waits
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open[w.id] = w
	if s.ended == nil && s.tasks.Go(b.decide) {
		s.ended = make(chan struct{})
	}
	s.wake() // it may have been decided already
}

func (b *Inbox) leave(w *waiter) {
	s := b.waits
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.open, w.id)
	if len(s.open) == 0 {
		s.wake() // that nothing is left to do
	}
}

// tell gives a decision to the call that waits for it, if there is one here.
func (s *waits) tell(d store.Submitted) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.open[d.ID]
	if w == nil {
		return
	}
	delete(s.open, d.ID)
	w.told <- d
}

// count records a decision if it made a turn. Each is made once, at one instance.
func (b *Inbox) count(ctx context.Context, d store.Submitted) {
	b.took(ctx, d)
	if d.Refused == nil && d.Created && !d.Steered {
		b.o.Metrics.TurnSubmitted(ctx, d.Tenant, d.Origin)
	}
}

// decided gives what became of rows that were decided here to the calls that wait
// for them here. Others hear of it from what the store announces.
func (b *Inbox) decided(ctx context.Context, rows []store.Submitted) {
	for _, d := range rows {
		b.count(ctx, d)
		b.steered(b.o.Tracer.Now(), d, telemetry.Span{}.Context())
		if errors.Is(d.Refused, model.ErrNotFound) {
			b.o.Logger.WarnContext(telemetry.Resume(ctx, d.Turn.Trace), "inbox: the thread of a submit was deleted before the input got to the queue",
				"thread", d.Turn.ThreadID, "turn", d.Turn.ID)
		}
		b.waits.tell(d)
	}
}

// try is when a thread that somebody waits for is tried next.
type try struct {
	thread string
	due    time.Time
	failed int // in a row
}

// decide asks for decisions, and tries to make them, until nobody waits or life ends.
func (b *Inbox) decide(life context.Context) {
	s := b.waits
	tries := map[string]*try{}
	var polled time.Time
	soon := false
	for {
		now := time.Now()
		var ids []string
		threads := map[string]bool{}
		every := pollOld
		s.mu.Lock()
		for _, w := range s.open {
			ids = append(ids, w.id)
			threads[w.thread] = true
			if now.Sub(w.since) < young {
				every = pollYoung
			}
		}
		if len(ids) == 0 || life.Err() != nil {
			close(s.ended)
			s.ended = nil
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()

		if soon {
			every = pollGap
		}
		if now.Sub(polled) >= every {
			soon = false
			_ = pace.Caught(b.o.Logger, "asking for decisions", func() error { b.ask(life, ids); return nil })
			polled = time.Now()
			continue // without those that are decided
		}

		for thread := range tries {
			if !threads[thread] {
				delete(tries, thread)
			}
		}
		next := polled.Add(every)
		var due []*try
		for thread := range threads {
			t := tries[thread]
			if t == nil {
				// Submit has just found it locked.
				t = &try{thread: thread, failed: 1}
				t.due = now.Add(tryAgain.After(t.failed))
				tries[thread] = t
			}
			if !t.due.After(now) {
				due = append(due, t)
			} else if t.due.Before(next) {
				next = t.due
			}
		}
		if len(due) > 0 {
			slices.SortFunc(due, func(a, b *try) int { return a.due.Compare(b.due) })
			if b.try(life, due[:min(b.o.Threads, len(due))]) {
				soon = true
			}
			continue
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-s.poll.C():
			soon = true
		case <-timer.C:
		case <-life.Done():
		}
		timer.Stop()
	}
}

// ask asks what became of the rows. An error is no news: the calls wait on, and
// Look logs that the database is away.
func (b *Inbox) ask(life context.Context, ids []string) {
	asking, cancel := store.Within(life)
	defer cancel()
	found, err := b.st.Decisions(asking, ids)
	if err != nil {
		return
	}
	for id, d := range found {
		d.ID = id
		b.waits.tell(d)
	}
}

// try moves rows of the threads. It reports whether one of them has none, because
// somebody else has decided them.
func (b *Inbox) try(life context.Context, due []*try) (others bool) {
	next := make(chan *try)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range min(b.o.Workers, len(due)) {
		wg.Go(func() {
			for t := range next {
				moved, err := b.move(life, t.thread)
				if moved > 0 {
					t.failed = 0
				}
				t.failed++
				t.due = time.Now().Add(tryAgain.After(t.failed))
				if moved == b.o.Rows {
					t.due = time.Now() // there may be more
				}
				if err == nil && moved == 0 {
					mu.Lock()
					others = true
					mu.Unlock()
				}
			}
		})
	}
	for _, t := range due {
		next <- t
	}
	close(next)
	wg.Wait()
	return others
}
