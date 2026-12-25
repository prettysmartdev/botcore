package engine

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// SettleFor is for the tests outside this package.
const SettleFor = settleFor

// asking runs an outage's loop on a database that takes some time for each
// answer, and gives the answer that is set.
type asking struct {
	*outage
	over  atomic.Int32
	takes atomic.Int64
	fails atomic.Bool
	log   strings.Builder
}

func ask(t *testing.T, lease time.Duration) *asking {
	a := &asking{}
	a.outage = newOutage(lease, func() { a.over.Add(1) }, slog.New(slog.NewTextHandler(&a.log, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.watch(ctx, func(context.Context) error {
			time.Sleep(time.Duration(a.takes.Load()))
			if a.fails.Load() {
				return errors.New("gone")
			}
			return nil
		})
	}()
	t.Cleanup(func() { cancel(); <-done })
	return a
}

// after lets time pass and says what has to be so then.
func (a *asking) after(t *testing.T, d time.Duration, settled bool, over int32) {
	t.Helper()
	time.Sleep(d)
	synctest.Wait()
	if a.settled() != settled || a.over.Load() != over {
		t.Fatalf("settled %v after %d calls; want %v after %d", a.settled(), a.over.Load(), settled, over)
	}
}

func TestOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 30*time.Second)
		a.after(t, 0, false, 0)
		a.after(t, 14*time.Second, false, 0)
		a.after(t, 2*time.Second, true, 1)
		a.after(t, time.Minute, true, 1)

		a.fails.Store(true)
		a.after(t, 2*time.Second, false, 1)
		a.fails.Store(false)
		a.after(t, 14*time.Second, false, 1)
		a.after(t, 3*time.Second, true, 2)

		// Another part of the instance can notice one too.
		a.asked(errors.New("gone"))
		a.after(t, 0, false, 2)
		a.after(t, 17*time.Second, true, 3)
		if a.log.Len() > 0 {
			t.Errorf("the log says\n%s", &a.log)
		}
	})
}

// A slow database is no outage, unless it hung for so long that leases ran out.
func TestSlowDatabaseSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 30*time.Second)
		a.takes.Store(int64(12 * time.Second))
		a.after(t, 28*time.Second, true, 1)
		for range 100 {
			a.after(t, 3*time.Second, true, 1)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 2*time.Second)
		a.after(t, 3*time.Second, true, 1)
		a.takes.Store(int64(10 * time.Second))
		a.after(t, 11*time.Second, false, 1)
		// Even if it goes on like that, there is time to take something over.
		settled := 0
		for range 100 {
			time.Sleep(time.Second)
			if a.settled() {
				settled++
			}
		}
		if settled < 50 {
			t.Errorf("settled for %d of 100 seconds", settled)
		}
	})
}

// If this process didn't run for a while, nor did the calls of its runners.
func TestStoodStill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 30*time.Second)
		a.after(t, 16*time.Second, true, 1)
		a.mu.Lock()
		a.seen = a.seen.Add(-time.Minute) // as if it had been stopped until now
		a.mu.Unlock()
		a.after(t, 0, false, 1)
		a.after(t, 14*time.Second, false, 1)
		a.after(t, 3*time.Second, true, 2)
	})
}

// The log says that nothing is taken over, once a minute.
func TestNeverSettledIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 30*time.Second)
		for i := range 180 { // it fails every ten seconds
			a.fails.Store(i%10 < 2)
			time.Sleep(time.Second)
		}
		synctest.Wait()
		if n := strings.Count(a.log.String(), "are not taken over"); n < 2 || n > 3 {
			t.Errorf("%d lines in three minutes:\n%s", n, &a.log)
		}
	})
}

// With a short lease, nobody waits for longer than it.
func TestOutageOfAShortLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := ask(t, 2*time.Second)
		a.after(t, 2*time.Second, true, 1)
	})
}
