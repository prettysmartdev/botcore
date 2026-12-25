package inbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// stored is a store with an inbox, whose threads others can have locked.
type stored struct {
	mu      sync.Mutex
	next    int
	rows    []row
	locked  map[string]bool // for Submit and MoveInbox
	decided map[string]store.Submitted
	refuse  error // what the mover decides instead of a turn
	blind   bool  // Decisions fails until somebody has tried to withdraw
	stuck   error // of Withdraw
	asked   int   // Decisions
	asking  int   // at once
}

type row struct{ id, thread, origin string }

func newStored() *stored {
	return &stored{locked: map[string]bool{}, decided: map[string]store.Submitted{}}
}

func (s *stored) set(change func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change()
}

// waiting is the ids of the rows that nobody has decided.
func (s *stored) waiting() (ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rows {
		ids = append(ids, r.id)
	}
	return ids
}

func (s *stored) put(thread, origin string) row {
	s.next++
	r := row{fmt.Sprint("row", s.next), thread, origin}
	s.rows = append(s.rows, r)
	return r
}

// move decides rows of the thread, as whoever has it locked does.
func (s *stored) move(thread string, limit int) (out []store.Submitted) {
	s.rows = slices.DeleteFunc(s.rows, func(r row) bool {
		if r.thread != thread || len(out) == limit {
			return false
		}
		d := store.Submitted{ID: r.id, Origin: r.origin, Created: true, Turn: model.Turn{ID: r.id, ThreadID: thread, Status: model.TurnQueued}}
		if s.refuse != nil {
			d.Refused, d.Turn.Status = s.refuse, model.TurnFailed
		}
		s.decided[r.id] = d
		out = append(out, d)
		return true
	})
	return out
}

func (s *stored) Submit(_ context.Context, thread string, _ store.Submission) (own store.Submitted, others []store.Submitted, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.put(thread, store.OriginAPI)
	if !s.locked[thread] {
		others = s.move(thread, rows)
	}
	if i := slices.IndexFunc(others, func(d store.Submitted) bool { return d.ID == r.id }); i >= 0 {
		own = others[i]
		return own, slices.Delete(others, i, i+1), own.Refused
	}
	return store.Submitted{ID: r.id, Created: true, Turn: model.Turn{ID: r.id, ThreadID: thread, Status: model.TurnPending}}, others, nil
}

func (s *stored) Decisions(_ context.Context, ids []string) (map[string]store.Submitted, error) {
	s.set(func() { s.asked++; s.asking++ })
	time.Sleep(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.asking--; s.asking > 0 {
		return nil, errors.New("two ask at once")
	}
	if s.blind {
		return nil, errBad
	}
	out := map[string]store.Submitted{}
	for _, id := range ids {
		if d, ok := s.decided[id]; ok {
			out[id] = d
		}
	}
	return out, nil
}

func (s *stored) Withdraw(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blind = false
	if s.stuck != nil {
		return false, s.stuck
	}
	n := len(s.rows)
	s.rows = slices.DeleteFunc(s.rows, func(r row) bool { return r.id == id })
	return len(s.rows) < n, nil
}

func (s *stored) InboxThreads(context.Context, int) (out []string, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rows {
		if !slices.Contains(out, r.thread) {
			out = append(out, r.thread)
		}
	}
	return out, nil
}

func (s *stored) MoveInbox(_ context.Context, thread string, limit int) ([]store.Submitted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.locked[thread] {
		return nil, store.ErrLocked
	}
	return s.move(thread, limit), nil
}

func (s *stored) PurgeInbox(context.Context, time.Duration, time.Duration) error { return nil }

// answer is what a call to Submit gave, and after how long.
type answer struct {
	store.Submitted
	err  error
	took time.Duration
}

func submitting(ctx context.Context, b *Inbox, thread string) <-chan answer {
	out := make(chan answer, 1)
	began := time.Now()
	go func() {
		d, err := b.Submit(ctx, thread, store.Submission{})
		out <- answer{d, err, time.Since(began)}
	}()
	return out
}

// A submit whose thread is locked waits until somebody has decided it, whoever
// that is, or its time is up. Time is the bubble's, so each number is exact.
func TestSubmitWaits(t *testing.T) {
	quiet := slog.New(slog.DiscardHandler)
	// in runs a scenario with a submit that waits for the thread "a".
	in := func(name string, fn func(t *testing.T, s *stored, b *Inbox, ctx context.Context, got <-chan answer)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newStored()
				s.locked["a"] = true
				b := New(s, Options{Logger: quiet})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				got := submitting(ctx, b, "a")
				synctest.Wait()
				fn(t, s, b, ctx, got)
				if ids := s.waiting(); len(ids) != 0 {
					t.Errorf("rows are left: %v", ids)
				}
				b.Settle(t.Context())
				b.waits.mu.Lock()
				defer b.waits.mu.Unlock()
				if b.waits.ended != nil || len(b.waits.open) != 0 {
					t.Error("it goes on, although nobody waits")
				}
			})
		})
	}
	decided := func(t *testing.T, a answer, from, to time.Duration) {
		t.Helper()
		if a.err != nil || a.Turn.ID != "row1" || a.Turn.Status != model.TurnQueued || !a.Created {
			t.Errorf("got %+v, %v; want its turn", a.Submitted, a.err)
		}
		if a.took < from || a.took > to {
			t.Errorf("it took %v; want %v to %v", a.took, from, to)
		}
	}

	in("told by the mover here", func(t *testing.T, s *stored, _ *Inbox, _ context.Context, got <-chan answer) {
		s.set(func() { s.blind = true }) // so the poll can't
		time.Sleep(2 * time.Second)
		s.set(func() { s.locked["a"] = false })
		decided(t, <-got, 2*time.Second, 2*time.Second+tryMost)
		s.set(func() { s.blind = false })
	})
	in("told by a look", func(t *testing.T, s *stored, b *Inbox, _ context.Context, got <-chan answer) {
		s.set(func() { s.blind = true })
		time.Sleep(2 * time.Second)
		s.set(func() { s.locked["a"] = false })
		if _, err := b.Look(t.Context()); err != nil {
			t.Fatal(err)
		}
		decided(t, <-got, 2*time.Second, 2*time.Second)
	})
	in("told by another submit", func(t *testing.T, s *stored, b *Inbox, ctx context.Context, got <-chan answer) {
		s.set(func() { s.blind = true })
		time.Sleep(2 * time.Second)
		s.set(func() { s.locked["a"] = false })
		if d, err := b.Submit(ctx, "a", store.Submission{}); err != nil || d.Turn.ID != "row2" {
			t.Errorf("the other submit: %+v, %v", d, err)
		}
		decided(t, <-got, 2*time.Second, 2*time.Second)
	})
	in("decided elsewhere, and the bus says so", func(t *testing.T, s *stored, b *Inbox, _ context.Context, got <-chan answer) {
		time.Sleep(2*time.Second + 20*time.Millisecond) // between two polls
		s.set(func() { s.move("a", 1) })
		b.Decided()
		decided(t, <-got, 2*time.Second, 2*time.Second+30*time.Millisecond)
	})
	in("decided elsewhere, and the bus is down", func(t *testing.T, s *stored, _ *Inbox, _ context.Context, got <-chan answer) {
		time.Sleep(2 * time.Second)
		s.set(func() { s.move("a", 1) })
		decided(t, <-got, 2*time.Second, 2*time.Second+pollOld+2*time.Millisecond)
	})
	in("refused by the mover", func(t *testing.T, s *stored, _ *Inbox, _ context.Context, got <-chan answer) {
		time.Sleep(time.Second)
		s.set(func() { s.refuse, s.locked["a"] = store.Refusal(store.RefusedBusy, "busy: full"), false })
		if a := <-got; !errors.Is(a.err, model.ErrBusy) || a.err.Error() != "busy: full" {
			t.Errorf("got %+v, %v; want busy", a.Submitted, a.err)
		}
	})
	in("never decided", func(t *testing.T, s *stored, _ *Inbox, _ context.Context, got <-chan answer) {
		a := <-got
		if a.err != ErrNotInTime || !errors.Is(a.err, model.ErrUnavailable) || a.took != DefaultWait {
			t.Errorf("got %+v, %v after %v; want %v after %v", a.Submitted, a.err, a.took, ErrNotInTime, DefaultWait)
		}
	})
	in("decided at the last moment", func(t *testing.T, s *stored, _ *Inbox, _ context.Context, got <-chan answer) {
		s.set(func() { s.blind = true })
		time.Sleep(DefaultWait - time.Second)
		s.set(func() { s.move("a", 1) })
		decided(t, <-got, DefaultWait, DefaultWait+time.Millisecond)
	})
	in("the caller goes", func(t *testing.T, _ *stored, b *Inbox, _ context.Context, got <-chan answer) {
		ctx, cancel := context.WithCancel(t.Context())
		second := submitting(ctx, b, "a")
		time.Sleep(time.Second)
		cancel()
		if a := <-second; !errors.Is(a.err, context.Canceled) {
			t.Errorf("got %+v, %v; want that the call was cancelled", a.Submitted, a.err)
		}
		<-got
	})

	t.Run("the call ends first", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newStored()
			s.locked["a"] = true
			b := New(s, Options{Logger: quiet})
			for within, want := range map[time.Duration]time.Duration{
				2500 * time.Millisecond: 2250 * time.Millisecond, 400 * time.Millisecond: 300 * time.Millisecond, time.Minute: DefaultWait} {
				ctx, cancel := context.WithTimeout(t.Context(), within)
				if a := <-submitting(ctx, b, "a"); a.err != ErrNotInTime || a.took != want || ctx.Err() != nil {
					t.Errorf("a call with %v ended with %v after %v; want %v after %v", within, a.err, a.took, ErrNotInTime, want)
				}
				cancel()
			}
			if ids := s.waiting(); len(ids) != 0 {
				t.Errorf("rows are left: %v", ids)
			}
		})
	})

	t.Run("many share one poll", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newStored()
			b := New(s, Options{Logger: quiet})
			var all []<-chan answer
			for i := range 200 {
				thread := fmt.Sprint("t", i%40)
				s.set(func() { s.locked[thread] = true })
				all = append(all, submitting(t.Context(), b, thread))
			}
			for _, got := range all {
				if a := <-got; a.err != ErrNotInTime {
					t.Fatalf("got %v; want %v, and never two polls at once", a.err, ErrNotInTime)
				}
			}
			// 20 in the first half second and 4 in each that follows.
			if s.asked > 70 {
				t.Errorf("200 submits asked %d times in 10 seconds; want about 60", s.asked)
			}
		})
	})

	t.Run("whom it tells", func(t *testing.T) {
		s := newStored()
		var elsewhere int
		var cancelled []store.RunningTurn
		b := New(s, Options{Logger: quiet, Elsewhere: func() { elsewhere++ },
			Cancelled: func(_ context.Context, r []store.RunningTurn) { cancelled = append(cancelled, r...) }})
		s.put("a", store.OriginApp)
		if _, err := b.Look(t.Context()); err != nil || elsewhere != 0 {
			t.Errorf("an app's row: %v, and others were told %d times; want never", err, elsewhere)
		}
		s.put("a", store.OriginAPI)
		s.put("a", store.OriginAPI)
		if _, err := b.Look(t.Context()); err != nil || elsewhere != 1 {
			t.Errorf("rows of calls elsewhere: %v, and others were told %d times; want once", err, elsewhere)
		}
		running := store.RunningTurn{Thread: "a", Turn: "t", Owner: "w"}
		b.decided(t.Context(), []store.Submitted{{ID: "x", Running: &running}})
		if !slices.Equal(cancelled, []store.RunningTurn{running}) {
			t.Errorf("told of the cancelled turns %v; want %v", cancelled, running)
		}
	})
}

// noPlace has no connection for a submit, for as long as that can wait.
type noPlace struct{ *stored }

func (*noPlace) Submit(ctx context.Context, _ string, s store.Submission) (own store.Submitted, others []store.Submitted, _ error) {
	select {
	case <-s.Stopping:
	case <-time.After(10 * time.Second):
	case <-ctx.Done():
	}
	return own, nil, store.ErrNoConnection
}

// When the instance stops, no submit uses up the time that its calls have.
func TestSubmitAtTheStop(t *testing.T) {
	at := func(name string, prepare func(*stored), want error, left int) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newStored()
				s.locked["a"] = true
				b := New(s, Options{Logger: slog.New(slog.DiscardHandler)})
				got := submitting(t.Context(), b, "a")
				synctest.Wait()
				time.Sleep(3 * time.Second)
				s.set(func() { prepare(s) })
				b.Stop()
				a := <-got
				if !errors.Is(a.err, want) || want == nil && a.Turn.ID != "row1" || a.took > 3*time.Second+2*time.Millisecond {
					t.Errorf("a submit that waited got %+v, %v after %v; want %v at once", a.Submitted, a.err, a.took, want)
				}
				if ids := s.waiting(); len(ids) != left {
					t.Errorf("%d rows are left; want %d", len(ids), left)
				}
				// One on a call that was open already.
				s.set(func() { s.stuck, s.locked["a"] = nil, true })
				if a := <-submitting(t.Context(), b, "a"); !errors.Is(a.err, ErrStopping) || a.took > time.Millisecond {
					t.Errorf("a submit after the stop got %+v, %v after %v; want %v at once", a.Submitted, a.err, a.took, ErrStopping)
				}
				if ids := s.waiting(); len(ids) != left {
					t.Errorf("%d rows are left after another submit; want %d", len(ids), left)
				}
				if a := <-submitting(t.Context(), b, "free"); a.err != nil {
					t.Errorf("a submit to a free thread after the stop: %v", a.err)
				}
				b.Settle(t.Context())
			})
		})
	}
	t.Run("without a connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := New(&noPlace{stored: newStored()}, Options{Logger: slog.New(slog.DiscardHandler)})
			got := submitting(t.Context(), b, "a")
			synctest.Wait()
			time.Sleep(time.Second)
			b.Stop()
			if a := <-got; !errors.Is(a.err, ErrStopping) || a.took != time.Second {
				t.Errorf("a submit that waited for a connection got %v after %v; want %v at once", a.err, a.took, ErrStopping)
			}
		})
	})
	at("withdrawn", func(*stored) {}, ErrStopping, 0)
	at("just decided", func(s *stored) { s.move("a", 1) }, nil, 0)
	at("the database is away", func(s *stored) { s.stuck = fmt.Errorf("%w: away", model.ErrUnavailable) }, ErrUnknown, 1)
}
