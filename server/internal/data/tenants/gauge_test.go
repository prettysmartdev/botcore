package tenants

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// tenantOf is the database's side: how much is stored, and how often it was
// asked.
type tenantOf struct {
	stored, asked atomic.Int64
	takes         time.Duration // for a count
	fails         atomic.Bool
}

var errAway = errors.New("away")

func (s *tenantOf) count(ctx context.Context, most int) (int, error) {
	s.asked.Add(1)
	n := min(int(s.stored.Load()), most) // as it was when the count began
	time.Sleep(s.takes)
	if s.fails.Load() {
		return 0, errAway
	}
	return n, ctx.Err()
}

func TestGauge(t *testing.T) {
	t.Run("one count a second, and ten near the limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			for name, tc := range map[string]struct{ stored, want int64 }{"far": {10, 1}, "near": {9000, 10}, "full": {10000, 10}} {
				g, s := New(10000), &tenantOf{}
				s.stored.Store(tc.stored)
				for range 1000 {
					err := g.Room(t.Context(), "acme", s.count)
					if full := name == "full"; errors.Is(err, model.ErrBusy) != full || !full && err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					time.Sleep(time.Millisecond)
				}
				if n := s.asked.Load(); n != tc.want {
					t.Errorf("%s from the limit, 1,000 submits in a second counted %d times; want %d", name, n, tc.want)
				}
			}
		})
	})

	t.Run("admitted here counts at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, s := New(3), &tenantOf{}
			s.stored.Store(1)
			var got []bool
			for range 4 {
				got = append(got, g.Room(t.Context(), "acme", s.count) == nil)
			}
			if fmt.Sprint(got) != "[true true false false]" || s.asked.Load() != 1 {
				t.Errorf("admitted %v with %d counts; want two more turns and one count", got, s.asked.Load())
			}
			if err := g.Room(t.Context(), "other", (&tenantOf{}).count); err != nil {
				t.Errorf("another tenant: %v", err)
			}
			// They end, and there is room again with the next count.
			s.stored.Store(0)
			time.Sleep(settling + 2*markGap)
			if err := g.Room(t.Context(), "acme", s.count); err != nil {
				t.Errorf("after the turns have ended: %v", err)
			}
		})
	})

	t.Run("nobody waits for another's count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, s := New(100), &tenantOf{takes: 2 * time.Second}
			room := func() (error, time.Duration) {
				began := time.Now()
				return g.Room(t.Context(), "acme", s.count), time.Since(began)
			}
			// Without a value, each counts for itself.
			for range 3 {
				go func() { _, _ = room() }()
			}
			time.Sleep(3 * time.Second)
			if n := s.asked.Load(); n != 3 {
				t.Errorf("three at once with nothing known counted %d times; want 3", n)
			}
			// The value is 3 seconds old: one counts, and the others go on.
			go func() { _, _ = room() }()
			synctest.Wait()
			if err, took := room(); err != nil || took != 0 {
				t.Errorf("beside a count: %v after %v; want to be admitted at once", err, took)
			}
			time.Sleep(3 * time.Second)
			if n := s.asked.Load(); n != 4 {
				t.Errorf("counted %d times; want one more", n-3)
			}
		})
	})

	t.Run("a count that fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, s := New(100), &tenantOf{}
			s.fails.Store(true)
			if err := g.Room(t.Context(), "acme", s.count); !errors.Is(err, errAway) {
				t.Errorf("with nothing known: %v; want the error of the count", err)
			}
			s.fails.Store(false)
			if err := g.Room(t.Context(), "acme", s.count); err != nil {
				t.Fatal(err)
			}
			s.fails.Store(true)
			time.Sleep(4 * time.Second)
			if err := g.Room(t.Context(), "acme", s.count); err != nil {
				t.Errorf("4 seconds after a count: %v; want that one to do", err)
			}
			time.Sleep(time.Second)
			if err := g.Room(t.Context(), "acme", s.count); !errors.Is(err, errAway) {
				t.Errorf("5 seconds after a count: %v; want the error of the count", err)
			}
		})
	})

	t.Run("what is admitted but not stored yet is not lost", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Every submit is stored a while after it was admitted, and many counts
			// run in between.
			const most = 50
			g, s := New(most), &tenantOf{takes: 3 * time.Millisecond}
			var admitted atomic.Int64
			var wg sync.WaitGroup
			for i := range 500 {
				wg.Go(func() {
					time.Sleep(time.Duration(i) * 3 * time.Millisecond)
					if g.Room(t.Context(), "acme", s.count) == nil {
						admitted.Add(1)
						time.Sleep(50 * time.Millisecond)
						s.stored.Add(1)
					}
				})
			}
			wg.Wait()
			if n := admitted.Load(); n != most {
				t.Errorf("%d were admitted; want %d", n, most)
			}
		})
	})

	t.Run("it forgets", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, s := New(100), &tenantOf{}
			for i := range mostTenants + 100 {
				if err := g.Room(t.Context(), fmt.Sprint(i), s.count); err != nil {
					t.Fatal(err)
				}
			}
			if n := len(g.all); n != mostTenants {
				t.Errorf("%d tenants are kept; want %d", n, mostTenants)
			}
			time.Sleep(keepFor)
			if err := g.Room(t.Context(), "acme", s.count); err != nil || len(g.all) != 1 {
				t.Errorf("after a minute, %d tenants are kept (%v); want the one that was asked for", len(g.all), err)
			}
		})
	})
}
