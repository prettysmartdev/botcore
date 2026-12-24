package engine

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var over atomic.Int32
		o := newOutage(30*time.Second, time.Second, func() { over.Add(1) })
		defer o.stop()
		// answers is time in which the database answers every second.
		answers := func(d time.Duration, err error) {
			for range d / time.Second {
				o.asked(err)
				time.Sleep(time.Second)
			}
			synctest.Wait()
		}
		want := func(when string, settled bool, calls int32) {
			t.Helper()
			if o.settled() != settled || over.Load() != calls {
				t.Fatalf("%s: settled %v after %d calls; want %v after %d", when, o.settled(), over.Load(), settled, calls)
			}
		}
		want("at the start", false, 0)
		answers(4*time.Second, nil)
		want("4 s after the start", false, 0)
		answers(2*time.Second, nil)
		want("6 s after the start", true, 1)
		answers(time.Minute, nil)
		want("much later", true, 1)

		answers(time.Second, errors.New("gone"))
		want("without the database", false, 1)
		answers(4*time.Second, nil)
		want("4 s after the outage", false, 1)
		answers(2*time.Second, nil)
		want("6 s after the outage", true, 2)

		// Nobody asked for a while: the machine slept, or a query hung.
		time.Sleep(6 * time.Second)
		want("after silence", false, 2)
		answers(4*time.Second, nil)
		want("4 s after the silence", false, 2)
		answers(2*time.Second, nil)
		want("6 s after the silence", true, 3)
	})
}

// With a short lease, nobody waits for longer than it.
func TestOutageOfAShortLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOutage(2*time.Second, time.Second, func() {})
		defer o.stop()
		o.asked(nil)
		time.Sleep(2 * time.Second)
		if !o.settled() {
			t.Error("it still waits after a lease's time")
		}
	})
}
