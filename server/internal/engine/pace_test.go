package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// timed is a store that notes when the loops of the engine ask it.
type timed struct {
	waited
	mu                           sync.Mutex
	began                        time.Time
	deletions, cancelled, peeked []time.Duration
	due                          []int // how many deletions each look finds
	err                          error
}

func (s *timed) note(at *[]time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	*at = append(*at, time.Since(s.began))
}

func (s *timed) TakeDeletions(context.Context, []store.RuntimeVersion, time.Duration, int) ([]model.Deletion, error) {
	s.note(&s.deletions)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.due) == 0 {
		return nil, s.err
	}
	n := s.due[0]
	s.due = s.due[1:]
	out := make([]model.Deletion, n)
	for i := range out {
		out[i] = model.Deletion{Runtime: "agent", Scope: model.Scope{"acme"}}
	}
	return out, nil
}

func (s *timed) CancelledOf(context.Context, []string) ([]store.RunningTurn, error) {
	s.note(&s.cancelled)
	return nil, s.err
}

func (s *timed) Peek(context.Context, string) (store.Peeked, error) {
	s.note(&s.peeked)
	return store.Peeked{Ready: true, Runtime: "misspelled", Tenant: "acme"}, nil
}

// loops is an engine that doesn't run, with a runner.
func loops(t *testing.T) (*timed, *Engine) {
	t.Helper()
	s := &timed{began: time.Now()}
	e, err := New(s, Filled(Options{}))
	if err != nil {
		t.Fatal(err)
	}
	e.Runners.Add(&dispatch.Runner{ID: "r", MaxTurns: 1, Conn: deaf{}, Drop: func() {},
		Runtimes: map[string]model.RuntimeInfo{"agent": {Version: "1"}}})
	return s, e
}

func (s *timed) want(t *testing.T, what string, got []time.Duration, ms ...int) {
	t.Helper()
	var want []time.Duration
	for _, n := range ms {
		want = append(want, time.Duration(n)*time.Millisecond)
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s at %v; want %v", what, got, want)
	}
}

func TestHowOftenTheEngineLooks(t *testing.T) {
	during := func(t *testing.T, d time.Duration) context.Context {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		t.Cleanup(cancel)
		return ctx
	}
	t.Run("deletions", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, e := loops(t)
			// A whole batch means that there may be more.
			s.due = []int{0, 0, e.o.Tuning.DeletionBatch, 1}
			time.AfterFunc(1500*time.Millisecond, e.nudgeDeletions)
			e.deliver(during(t, 3500*time.Millisecond))
			s.want(t, "it looked for deletions", s.deletions, 0, 1000, 1500, 1500, 2000, 3000)
		})
	})
	t.Run("deletions that can't be read", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, e := loops(t)
			s.err = errors.New("no answer")
			time.AfterFunc(1500*time.Millisecond, e.nudgeDeletions)
			e.deliver(during(t, 2500*time.Millisecond))
			s.want(t, "it looked for deletions", s.deletions, 0, 1000, 1500, 2000)
		})
	})
	t.Run("cancels", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, e := loops(t)
			e.Runners.Drop(e.Runners.ByID("r")) // it may look once at the start, for nobody
			for _, at := range []time.Duration{time.Second, 5 * time.Second} {
				time.AfterFunc(at, func() { e.heard(bus.Cancelled, nil, false) })
			}
			time.AfterFunc(500*time.Millisecond, func() {
				e.Runners.Add(&dispatch.Runner{ID: "r2", MaxTurns: 1, Conn: deaf{}, Drop: func() {}})
			})
			e.watchCancels(during(t, time.Hour))
			s.want(t, "it looked for cancels", s.cancelled, 1000, 5000)
		})
	})
	t.Run("turns without a runner", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, e := loops(t)
			e.waits.woken("a")
			e.reportWaiting(during(t, 15*time.Second))
			s.want(t, "it looked at the thread", s.peeked, 10000, 12000, 14000)
		})
	})
	t.Run("whether the database answers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, e := loops(t)
			var asked []time.Duration
			e.outage.over = func() {}
			e.outage.watch(during(t, 4500*time.Millisecond), func(context.Context) error {
				s.note(&asked)
				if len(asked) == 2 {
					time.Sleep(300 * time.Millisecond) // which moves none of the others
				}
				return nil
			})
			s.want(t, "it asked", asked, 0, 1000, 2000, 3000, 4000)
		})
	})
}

// A turn that only such runners are here for as let it go waits longer each time.
func TestHowLongARefusedTurnWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffers(func() {})
		r := &dispatch.Runner{ID: "r"}
		p := store.Peeked{Owner: "r", LeaseExpired: true, Head: "turn"}
		for i, want := range []int{100, 200, 400, 800, 1600, 3200, 6400, 10000, 10000, 10000, 10000, 10000, 10000} {
			o.lapsed("a", p)
			began := time.Now()
			for len(o.order("a", p, []*dispatch.Runner{r})) == 0 {
				time.Sleep(time.Millisecond)
			}
			if got := time.Since(began); got != time.Duration(want)*time.Millisecond {
				t.Errorf("after %d offers it waited %v; want %d ms", i+1, got, want)
			}
		}
	})
}

// The pause after a hand-over that failed grows, and begins anew after one that
// worked. It is only that thread's, and is forgotten after a while.
func TestHowLongAThreadThatWentBackWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		due := 0
		o := newOffers(func() { due++ })
		runners := []*dispatch.Runner{{ID: "r"}}
		p := store.Peeked{Head: "turn"}
		waits := func(want ...int) {
			t.Helper()
			for _, ms := range want {
				o.goesBack("a", "r", p, false)
				if len(o.order("b", p, runners)) != 1 {
					t.Error("another thread waits too")
				}
				began, before := time.Now(), due
				for len(o.order("a", p, runners)) == 0 {
					time.Sleep(time.Millisecond)
				}
				synctest.Wait()
				if got := time.Since(began); got != time.Duration(ms)*time.Millisecond || due != before+1 {
					t.Errorf("it waited %v, and was looked at %d times after that; want %d ms and once", got, due-before, ms)
				}
			}
		}
		waits(100, 200, 400, 800, 1600, 3200, 6400, 10000, 10000)
		o.handedOver("a")
		waits(100, 200)
		// Another instance handed it over, so these failures don't follow each other.
		p.Attempts = 1
		waits(100, 200)
		p = store.Peeked{Head: "next"}
		waits(100, 200, 400)
		o.goesBack("a", "r", p, false)
		p.Head = "last"
		if len(o.order("a", p, runners)) != 1 {
			t.Error("the pause of a turn that is over holds the next one up")
		}
		for i := range 1000 {
			o.goesBack(fmt.Sprint(i), "r", p, false)
		}
		time.Sleep(keepOffers + time.Second)
		o.goesBack("last", "r", p, false)
		if len(o.back) != 1 || len(o.unsent) != 1 {
			t.Errorf("%d and %d threads are remembered; want 1", len(o.back), len(o.unsent))
		}
	})
}

// If botcore failed at the stream of one runner, only that one waits, and after the
// pause it comes last.
func TestWhoWaitsAfterAFailureAtAStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		due := 0
		o := newOffers(func() { due++ })
		a, b := &dispatch.Runner{ID: "a"}, &dispatch.Runner{ID: "b"}
		p := store.Peeked{Head: "turn"}
		gives := func(when string, want ...*dispatch.Runner) {
			t.Helper()
			if got := o.order("t", p, []*dispatch.Runner{a, b}); !slices.Equal(got, want) {
				t.Errorf("%s: got %d runners, %v; want %v", when, len(got), got, want)
			}
		}
		o.goesBack("t", "a", p, true)
		gives("after a failure at a", b)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if due != 1 {
			t.Errorf("it was looked at %d times after the pause; want once", due)
		}
		gives("after the pause", b, a)
		o.goesBack("t", "b", p, true)
		gives("after a failure at each")
		time.Sleep(200 * time.Millisecond)
		gives("after that pause", a, b)
		o.goesBack("t", "a", p, false)
		gives("after a failure before the offer")
	})
}

// A thread counts as paused until its pause is over, and once if it has two.
func TestHowManyThreadsArePaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffers(func() {})
		p := store.Peeked{Owner: "r", LeaseExpired: true, Head: "turn"}
		o.goesBack("a", "r", p, false)
		o.lapsed("a", p)
		o.lapsed("b", p)
		o.lapsed("b", p)
		for _, want := range []int{2, 1, 0} {
			if got := o.paused(); got != want {
				t.Errorf("%d threads are paused; want %d", got, want)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}
