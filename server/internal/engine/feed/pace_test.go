package feed

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
)

// timed is a store that notes when the log and the threads were read.
type timed struct {
	store.Store
	began       time.Time
	page        store.Page
	err         error
	tail, asked []time.Duration
}

func (s *timed) CatchUps(int) int { return 1 }

func (s *timed) Tail(ctx context.Context, _ model.Position, _ int) (store.Page, error) {
	if ctx.Err() != nil {
		return store.Page{}, ctx.Err() // the end can cut a wait short, and then one more read begins
	}
	s.tail = append(s.tail, time.Since(s.began))
	return s.page, s.err
}

func (s *timed) Threads(context.Context, []string) ([]model.Thread, error) {
	s.asked = append(s.asked, time.Since(s.began))
	return nil, errors.New("no answer")
}

func gaps(at []time.Duration) (out []int) {
	for i := 1; i < len(at); i++ {
		out = append(out, int((at[i] - at[i-1]).Milliseconds()))
	}
	return out
}

func timedFeed(t *testing.T, s *timed) *Feed {
	t.Helper()
	s.began = time.Now()
	tuned := config.Tuned()
	f, err := New(s, Options{Poll: time.Second, Checkpoint: tuned.FeedCheckpoint, Page: tuned.FeedPage, Recent: tuned.FeedRecent,
		Queue: tuned.FeedQueue, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	f.emptySince = time.Now().Add(24 * time.Hour) // as with a reader
	return f
}

func TestHowOftenItReadsTheLog(t *testing.T) {
	reads := func(t *testing.T, s *timed, until time.Duration) []int {
		f := timedFeed(t, s)
		ctx, cancel := context.WithTimeout(t.Context(), until)
		defer cancel()
		f.follow(ctx)
		return gaps(s.tail)
	}
	t.Run("nothing happens", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if got, want := reads(t, &timed{}, 3500*time.Millisecond), []int{1000, 1000, 1000}; !slices.Equal(got, want) {
				t.Errorf("it read after %v ms; want %v", got, want)
			}
		})
	})
	t.Run("a transaction holds events back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &timed{page: store.Page{End: model.Position{N: 1}, Stored: model.Position{N: 2}}}
			if got, want := reads(t, s, 950*time.Millisecond), []int{10, 20, 40, 80, 160, 200, 200, 200}; !slices.Equal(got, want) {
				t.Errorf("it read after %v ms; want %v", got, want)
			}
		})
	})
	t.Run("the reads fail", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			got := reads(t, &timed{err: errors.New("no answer")}, 5*time.Minute)
			if len(got) < 50 {
				t.Fatalf("it read after %v ms", got)
			}
			random := false
			for i, ms := range got {
				want := 5000
				if i < 9 {
					want = 10 << i
				}
				if ms < want/2 || ms > want {
					t.Errorf("after failure %d it waited %d ms; want %d to %d", i+1, ms, want/2, want)
				}
				random = random || i > 10 && ms != got[i-1]
			}
			if !random {
				t.Error("the waits are not random")
			}
		})
	})
}

// Threads that readers name are looked for at each checkpoint, and when one was
// deleted. Deletions within a moment share a look.
func TestHowOftenItLooksForDeletedThreads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &timed{}
		f := timedFeed(t, s)
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		time.AfterFunc(time.Second, func() {
			sel := model.Selector{Thread: "a"}
			f.mu.Lock()
			f.readers.add(&reader{sel: sel})
			f.mu.Unlock()
		})
		for _, at := range []time.Duration{12000, 12010, 12020} {
			time.AfterFunc(at*time.Millisecond, func() { f.Heard(bus.Deleted) })
		}
		f.watchDeleted(ctx)
		if want := []time.Duration{10 * time.Second, 12 * time.Second, 12100 * time.Millisecond, 20 * time.Second}; !slices.Equal(s.asked, want) {
			t.Errorf("it looked at %v; want %v", s.asked, want)
		}
	})
}
