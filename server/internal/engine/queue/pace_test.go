package queue_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
)

// timed is a source that notes when it was asked.
type timed struct {
	source
	began time.Time
	at    []time.Duration
}

func (s *timed) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	s.at = append(s.at, time.Since(s.began))
	return s.source.Ready(ctx, runtimes, runners, limit, perTenant)
}

// A wake doesn't move the sweeps, and what comes during a look causes one more, after an
// interval at most. A failure changes nothing.
func TestHowOftenTheQueueLooks(t *testing.T) {
	for name, err := range map[string]error{"": nil, "with failures": errors.New("no answer")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := &timed{began: time.Now()}
				src.set(err, "a")
				q := build(t, src, queue.Options{Sweep: time.Second})
				ctx, cancel := context.WithTimeout(t.Context(), 5500*time.Millisecond)
				defer cancel()
				for _, at := range []time.Duration{1300, 3200, 3300} {
					time.AfterFunc(at*time.Millisecond, func() { _ = q.Wake(ctx, driver.Wake{Thread: "a"}) })
				}
				calls := 0
				if err := q.Run(ctx, 1, func(context.Context, driver.Wake) error {
					if calls++; calls == 5 { // the one that begins after 3 seconds
						time.Sleep(1500 * time.Millisecond)
					}
					return nil
				}); err != nil {
					t.Error(err)
				}
				var want []time.Duration
				for _, ms := range []time.Duration{0, 1000, 1300, 2000, 3000, 4000, 4000, 4500, 5000} {
					want = append(want, ms*time.Millisecond)
				}
				if !slices.Equal(src.at, want) {
					t.Errorf("it looked at %v; want %v", src.at, want)
				}
			})
		})
	}
}
