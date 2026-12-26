package inbox

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// timed is a store that notes when it was asked.
type timed struct {
	*stored
	mu           sync.Mutex
	began        time.Time
	looks, moves []time.Duration
	fails        int // looks
}

func (s *timed) InboxThreads(ctx context.Context, limit int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.looks = append(s.looks, time.Since(s.began))
	if s.fails--; s.fails >= 0 {
		return nil, errBad
	}
	return s.stored.InboxThreads(ctx, limit)
}

func (s *timed) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.moves = append(s.moves, time.Since(s.began))
	return s.stored.MoveInbox(ctx, thread, limit)
}

// gaps are the times between those in at, in milliseconds.
func gaps(at []time.Duration) (out []int) {
	for i := 1; i < len(at); i++ {
		out = append(out, int((at[i] - at[i-1]).Round(time.Millisecond).Milliseconds()))
	}
	return out
}

func TestHowOftenItLooks(t *testing.T) {
	run := func(name string, fails int, until time.Duration, during func(b *Inbox), want ...int) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &timed{stored: newStored(), began: time.Now(), fails: fails}
				b := build(t, s, Options{})
				ctx, cancel := context.WithTimeout(t.Context(), until)
				defer cancel()
				if during != nil {
					time.AfterFunc(150*time.Millisecond, func() { during(b) })
				}
				b.Run(ctx)
				if got := gaps(s.looks); !slices.Equal(got, want) {
					t.Errorf("it looked after %v ms; want %v", got, want)
				}
			})
		})
	}
	run("nothing happens", 0, 450*time.Millisecond, nil, 100, 100, 100, 100)
	run("something is expected", 0, 600*time.Millisecond, func(b *Inbox) { b.Expect("") },
		100, 50, 1, 2, 4, 8, 16, 32, 64, 100, 100, 100)
	run("the look fails", 2, 2250*time.Millisecond, nil, 1000, 1000, 100, 100)
	run("the look fails and something is expected", 1, 300*time.Millisecond, func(b *Inbox) { b.Expect("") },
		150, 1, 2, 4, 8, 16, 32, 64)
}

// A thread that can't be moved is due again after a wait that doubles.
func TestHowOftenALateThreadIsTried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newStored()
		s.put("a", store.OriginApp)
		s.locked["a"] = true
		b := build(t, s, Options{})
		for i, want := range []int{50, 100, 200, 400, 800, 1000, 1000, 1000} {
			if _, err := b.Look(t.Context()); err != nil {
				t.Fatal(err)
			}
			wait := time.Until(b.late["a"].due)
			if wait != time.Duration(want)*time.Millisecond {
				t.Errorf("after failure %d it waits %v; want %d ms", i+1, wait, want)
			}
			time.Sleep(wait)
		}
	})
}

// So is one that a call waits for, but sooner.
func TestHowOftenAWaitingSubmitIsTried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &timed{stored: newStored(), began: time.Now()}
		s.locked["a"] = true
		b := build(t, s, Options{Wait: 1300 * time.Millisecond})
		<-submitting(t.Context(), b, "a")
		synctest.Wait()
		// It asks for decisions between them, which takes a millisecond here.
		want := []int{5, 10, 20, 40, 80, 160, 250, 250, 250}
		got := gaps(append([]time.Duration{0}, s.moves...))
		if len(got) < len(want) {
			t.Fatalf("it was tried after %v ms; want %v", got, want)
		}
		for i, w := range want {
			if got[i] < w || got[i] > w+2 {
				t.Errorf("it was tried after %v ms; want %v", got, want)
				break
			}
		}
	})
}
