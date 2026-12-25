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
	"github.com/prettysmartdev/botcore/server/internal/data/store"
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
	// DefaultWait is how long a submit waits at most until it is decided.
	DefaultWait = 10 * time.Second
	// It ends this much before the call does, so that the caller still gets the
	// answer. For a call with little time left, that is a quarter of it.
	early = 250 * time.Millisecond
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
	// A thread that somebody waits for is tried again after tryFirst, and then
	// twice as long each time, up to tryMost.
	tryFirst = 5 * time.Millisecond
	tryMost  = 250 * time.Millisecond
)

// waits are the submits that wait to be decided. They have rows in the inbox, and
// hold no connection. One goroutine asks and tries for all of them, for as long as
// there are any. It isn't part of Run, because calls go on after that has ended.
type waits struct {
	mu    sync.Mutex
	open  map[string]*waiter // by the id of the row
	ended chan struct{}      // closed when the goroutine has; nil if none runs
	poll  chan struct{}      // says to ask now

	stop     sync.Once
	stopping chan struct{} // closed by Stop
	life     context.Context
	end      context.CancelFunc
}

type waiter struct {
	id, thread string
	since      time.Time
	told       chan store.Submitted // has room for one
}

func newWaits() *waits {
	w := &waits{open: map[string]*waiter{}, poll: make(chan struct{}, 1), stopping: make(chan struct{})}
	w.life, w.end = context.WithCancel(context.Background())
	return w
}

// Submit stores input and returns when it is decided. If that takes too long, or
// this instance stops, the input is withdrawn.
func (b *Inbox) Submit(ctx context.Context, thread string, s store.Submission) (store.Submitted, error) {
	began := time.Now()
	own, others, err := b.st.Submit(ctx, thread, s)
	b.decided(ctx, others)
	if err != nil {
		return store.Submitted{}, err
	}
	if own.Turn.Status != model.TurnPending {
		return outcome(own)
	}
	w := &waiter{id: cmp.Or(own.ID, own.Turn.ID), thread: thread, since: time.Now(), told: make(chan store.Submitted, 1)}
	b.enter(w)
	defer b.leave(w)
	most := b.o.Wait
	if end, ok := ctx.Deadline(); ok {
		left := end.Sub(began)
		most = min(most, left-min(early, left/4))
	}
	timer := time.NewTimer(time.Until(began.Add(most)))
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
			b.o.Logger.Warn("inbox: a submit was withdrawn, because it was not decided in time",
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
// It is for the time after the last call.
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
		b.waits.end()
	}
}

// Decided says that another instance has decided submits.
func (b *Inbox) Decided() { b.waits.wake() }

func (s *waits) wake() {
	select {
	case s.poll <- struct{}{}:
	default:
	}
}

func (b *Inbox) enter(w *waiter) {
	s := b.waits
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open[w.id] = w
	if s.ended == nil {
		s.ended = make(chan struct{})
		go b.decide()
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

// tell gives a decision to the call that waits for it, and reports whether there
// is one here.
func (s *waits) tell(d store.Submitted) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.open[d.ID]
	if w == nil {
		return false
	}
	delete(s.open, d.ID)
	w.told <- d
	return true
}

// decided passes on what became of rows that were decided here.
func (b *Inbox) decided(ctx context.Context, rows []store.Submitted) {
	elsewhere := false
	var running []store.RunningTurn
	for _, d := range rows {
		if errors.Is(d.Refused, model.ErrNotFound) {
			b.o.Logger.Warn("inbox: the thread of a submit was deleted before the input got to the queue",
				"thread", d.Turn.ThreadID, "turn", d.Turn.ID)
		}
		if d.Running != nil {
			running = append(running, *d.Running)
		}
		if !b.waits.tell(d) && d.Origin == store.OriginAPI {
			elsewhere = true
		}
	}
	if elsewhere && b.o.Elsewhere != nil {
		b.o.Elsewhere()
	}
	if len(running) > 0 && b.o.Cancelled != nil {
		b.o.Cancelled(ctx, running)
	}
}

// try is when a thread that somebody waits for is tried next.
type try struct {
	thread string
	due    time.Time
	wait   time.Duration
}

// decide asks for decisions, and tries to make them, until nobody waits.
func (b *Inbox) decide() {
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
		if len(ids) == 0 {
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
			b.ask(ids)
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
				t = &try{thread: thread, due: now.Add(tryFirst), wait: tryFirst}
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
			if b.try(due[:min(threadsAtOnce, len(due))]) {
				soon = true
			}
			continue
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-s.poll:
			soon = true
		case <-timer.C:
		}
		timer.Stop()
	}
}

// ask asks what became of the rows. An error is no news: the calls wait on, and
// Look logs that the database is away.
func (b *Inbox) ask(ids []string) {
	asking, cancel := store.Within(b.waits.life)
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
func (b *Inbox) try(due []*try) (others bool) {
	next := make(chan *try)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range min(workers, len(due)) {
		wg.Go(func() {
			for t := range next {
				asking, cancel := store.Within(b.waits.life)
				moved, err := b.st.MoveInbox(asking, t.thread, rows)
				cancel()
				b.decided(b.waits.life, moved)
				if len(moved) > 0 {
					t.wait = tryFirst
				} else {
					t.wait = min(2*t.wait, tryMost)
				}
				t.due = time.Now().Add(t.wait)
				if len(moved) == rows {
					t.due = time.Now() // there may be more
				}
				if err == nil && len(moved) == 0 {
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
