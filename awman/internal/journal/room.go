package journal

import (
	"context"
	"slices"
	"sync"
)

// room is an amount that is shared out, such as the bytes of the bodies that may
// be in memory. Who finds too little of it waits, and gets it in the order of
// arrival, so that a large share isn't passed over for ever.
type room struct {
	mu      sync.Mutex
	free    int64
	waiting []*waiter
}

type waiter struct {
	size  int64
	ready chan struct{}
}

func newRoom(size int64) *room { return &room{free: size} }

// take waits until size is free, or ctx is over. No more may be asked for than
// there is in all. give has to be called for what it took.
func (r *room) take(ctx context.Context, size int64) error {
	r.mu.Lock()
	if ctx.Err() == nil && len(r.waiting) == 0 && r.free >= size {
		r.free -= size
		r.mu.Unlock()
		return nil
	}
	w := &waiter{size: size, ready: make(chan struct{})}
	r.waiting = append(r.waiting, w)
	r.mu.Unlock()
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if at := slices.Index(r.waiting, w); at >= 0 {
		r.waiting = slices.Delete(r.waiting, at, at+1)
	} else {
		// It came in the same moment.
		r.free += size
	}
	r.next()
	return ctx.Err()
}

func (r *room) give(size int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.free += size
	r.next()
}

// next lets in those that there is room for. r.mu is held.
func (r *room) next() {
	for len(r.waiting) > 0 && r.waiting[0].size <= r.free {
		w := r.waiting[0]
		r.waiting = slices.Delete(r.waiting, 0, 1)
		r.free -= w.size
		close(w.ready)
	}
}
