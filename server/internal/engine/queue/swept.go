package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
)

// Swept is another queue driver with the sweep of the built-in one behind it.
// The sweep finds the threads whose wake the driver lost, and those whose time
// has come if the driver can't delay. It looks at them itself: a wake for them
// could get lost the same way.
type Swept struct {
	d     driver.Queue
	sweep *Builtin
}

// NewSwept puts sweep behind d.
func NewSwept(d driver.Queue, sweep *Builtin) *Swept { return &Swept{d: d, sweep: sweep} }

// Info describes the driver.
func (q *Swept) Info() driver.QueueInfo { return q.d.Info() }

// Wake passes a wake on to the driver. One without a thread only makes the
// sweep look now. One for later stays here if the driver can't delay: the
// store has the time, and the sweep goes by that.
func (q *Swept) Wake(ctx context.Context, tx driver.Tx, w driver.Wake) error {
	if w.Thread == "" {
		return q.sweep.Wake(ctx, tx, w)
	}
	if !q.d.Info().Delays && w.At.After(time.Now()) {
		return nil
	}
	return q.d.Wake(ctx, tx, w)
}

// Run runs the driver and the sweep. Together they call next on at most n
// goroutines. If the driver stops before ctx ends, that is an error.
func (q *Swept) Run(ctx context.Context, n int, next driver.Next) error {
	n = max(n, 1)
	slots := make(chan struct{}, n)
	limited := func(ctx context.Context, w driver.Wake) error {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		defer func() { <-slots }()
		return next(ctx, w)
	}
	running, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { _ = q.sweep.Run(running, n, limited) })
	err := q.d.Run(running, n, limited)
	if err == nil && ctx.Err() == nil {
		err = errors.New("it returned before it was told to stop")
	}
	if err != nil {
		return fmt.Errorf("queue driver %q: %w", q.d.Info().Name, err)
	}
	return nil
}
