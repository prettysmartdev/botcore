package queuetest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
)

// Mode is how a Throwaway misbehaves.
type Mode struct {
	Name string
	// Copies is how often each wake is delivered. 0 loses it.
	Copies int
	// Late is how long each copy waits. The second waits twice as long.
	Late time.Duration
}

// Modes are the ways in which a driver may let botcore down.
var Modes = []Mode{
	{Name: "once", Copies: 1},
	{Name: "twice", Copies: 2, Late: time.Millisecond},
	{Name: "late", Copies: 1, Late: 50 * time.Millisecond},
	{Name: "twice and late", Copies: 2, Late: 40 * time.Millisecond},
	{Name: "lost"},
}

// Throwaway is a queue driver with as little to offer as the contract allows:
// it keeps wakes in memory, shares no transaction and can't delay. It exists
// to keep the contract honest while there is one real driver.
type Throwaway struct {
	mode Mode

	mu      sync.Mutex
	wakes   []driver.Wake
	more    chan struct{} // closed and replaced when wakes grows
	misused error
}

// NewThrowaway builds one that fails the test, at its end, if botcore broke
// its side of the contract.
func NewThrowaway(t testing.TB, m Mode) *Throwaway {
	q := &Throwaway{mode: m, more: make(chan struct{})}
	t.Cleanup(func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.misused != nil {
			t.Error(q.misused)
		}
	})
	return q
}

// Info implements driver.Queue.
func (q *Throwaway) Info() driver.QueueInfo { return driver.QueueInfo{Name: "throwaway"} }

// Wake implements driver.Queue.
func (q *Throwaway) Wake(_ context.Context, tx driver.Tx, w driver.Wake) error {
	if tx != nil || w.Thread == "" || w.At.After(time.Now()) {
		q.mu.Lock()
		q.misused = fmt.Errorf("a driver that shares no transaction and can't delay was given %+v with transaction %v", w, tx)
		q.mu.Unlock()
	}
	for i := range q.mode.Copies {
		q.after(time.Duration(i+1)*q.mode.Late, w)
	}
	return nil
}

func (q *Throwaway) after(wait time.Duration, w driver.Wake) {
	if wait > 0 {
		time.AfterFunc(wait, func() { q.after(0, w) })
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.wakes = append(q.wakes, w)
	close(q.more)
	q.more = make(chan struct{})
}

// take returns the next wake, or waits for one. False means that ctx ended.
func (q *Throwaway) take(ctx context.Context) (driver.Wake, bool) {
	for ctx.Err() == nil {
		q.mu.Lock()
		more := q.more
		if len(q.wakes) > 0 {
			w := q.wakes[0]
			q.wakes = q.wakes[1:]
			q.mu.Unlock()
			return w, true
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-more:
		}
	}
	return driver.Wake{}, false
}

// Run implements driver.Queue.
func (q *Throwaway) Run(ctx context.Context, n int, next driver.Next) error {
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			for {
				w, ok := q.take(ctx)
				if !ok {
					return
				}
				if next(ctx, w) != nil {
					q.after(5*time.Millisecond, w)
				}
			}
		})
	}
	wg.Wait()
	return nil
}
