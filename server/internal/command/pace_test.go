package command

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// timed is a store that notes when it was asked, and says that it is away for the
// first few times.
type timed struct {
	store.Store
	mu     sync.Mutex
	began  time.Time
	at     []time.Duration
	unwell int
}

func (s *timed) ask() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.at = append(s.at, time.Since(s.began))
	if len(s.at) <= s.unwell {
		return model.ErrUnavailable
	}
	return nil
}

func (s *timed) Token(context.Context, string) (model.Token, error) { return model.Token{}, s.ask() }

func (s *timed) GoodTokens(_ context.Context, ids []string) ([]string, error) { return ids, s.ask() }

func (s *timed) want(t *testing.T, what string, ms ...int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var want []time.Duration
	for _, n := range ms {
		want = append(want, time.Duration(n)*time.Millisecond)
	}
	if !slices.Equal(s.at, want) {
		t.Errorf("%s at %v; want %v", what, s.at, want)
	}
}

func TestHowOftenTheCommandLayerLooks(t *testing.T) {
	quiet := slog.New(slog.DiscardHandler)
	t.Run("tokens of open calls", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			for _, unwell := range []int{0, 2} { // a failure changes nothing
				s := &timed{began: time.Now(), unwell: unwell}
				a := newAccess(s, "", quiet)
				leave := a.watch("a", func() {})
				time.Sleep(7 * time.Second)
				also := a.watch("b", func() {}) // which let a caller in that nobody has looked at
				time.Sleep(4 * time.Second)
				leave()
				also()
				time.Sleep(time.Minute)
				s.want(t, "it read the tokens", 0, 5000, 7000, 10000)
			}
		})
	})
	t.Run("whether the database is back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &timed{began: time.Now(), unwell: 3}
			beside := pace.NewTasks()
			defer beside.Close()
			log := watchOutages(beside, s, slog.New(slog.NewTextHandler(io.Discard, nil)))
			log.Error("a call failed", "err", model.ErrUnavailable)
			time.Sleep(time.Minute)
			s.want(t, "it asked", 0, 1000, 2000, 3000)
		})
	})
	t.Run("whether the tables are newer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &timed{began: time.Now()}
			// An outage, and a look that finds nothing after one that did, begin again.
			said := []error{nil, model.ErrUnreachable, model.ErrSchemaTooNew, nil, model.ErrSchemaTooNew, model.ErrSchemaTooNew}
			newer := awaitNewer(t.Context(), quiet, func(context.Context) error {
				_ = s.ask()
				return said[len(s.at)-1]
			})
			if !newer {
				t.Error("it gave up")
			}
			s.want(t, "it looked", 0, 5000, 10000, 11000, 16000, 17000)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if awaitNewer(ctx, quiet, func(context.Context) error { return nil }) {
				t.Error("tables that stay as they are became newer")
			}
		})
	})
	t.Run("a bridge that fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, calls := &timed{began: time.Now()}, make(brittle)
			b := &bridges{all: []BridgeOptions{{Bridge: calls, Receive: []string{"in"}}}, ids: []Identity{Local()}, retry: time.Second, log: quiet}
			ctx, cancel := context.WithTimeout(t.Context(), 3500*time.Millisecond)
			defer cancel()
			go func() {
				for range calls {
					_ = s.ask()
				}
			}()
			b.run(ctx)
			close(calls)
			s.want(t, "it received", 0, 1000, 2000, 3000)
		})
	})
}
