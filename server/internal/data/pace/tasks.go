package pace

import (
	"context"
	"sync"
)

// Tasks are what goes on for an owner beside the calls to it, such as a read that
// many calls share. No call waits for the end of one, so the owner does, before it
// closes what they use, such as the database.
type Tasks struct {
	ctx context.Context
	end context.CancelFunc

	mu    sync.Mutex
	ended bool
	wg    sync.WaitGroup
}

// NewTasks returns Tasks of which none runs. Close has to follow.
func NewTasks() *Tasks {
	t := &Tasks{}
	t.ctx, t.end = context.WithCancel(context.Background())
	return t
}

// Go runs fn in a goroutine, with a context that ends with the tasks. After End it
// does nothing and reports false.
func (t *Tasks) Go(fn func(ctx context.Context)) bool {
	if !t.enter() {
		return false
	}
	go func() {
		defer t.wg.Done()
		fn(t.ctx)
	}()
	return true
}

// Do runs fn here, for what others call from goroutines of theirs. After End it does
// nothing and reports false.
func (t *Tasks) Do(fn func()) bool {
	if !t.enter() {
		return false
	}
	defer t.wg.Done()
	fn()
	return true
}

func (t *Tasks) enter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.ended {
		t.wg.Add(1) // never beside Wait, which comes after ended
	}
	return !t.ended
}

// Ended reports whether End was called.
func (t *Tasks) Ended() bool { return t.ctx.Err() != nil }

// End tells the tasks to end and lets none begin any more. It doesn't wait.
func (t *Tasks) End() {
	t.mu.Lock()
	t.ended = true
	t.mu.Unlock()
	t.end()
}

// Close is End, and returns when no task runs. A task can't call it.
func (t *Tasks) Close() {
	t.End()
	t.wg.Wait()
}
