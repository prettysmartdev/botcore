package feed

import (
	"context"
	"slices"
	"sync"
)

// turns decides who may read the database next for a single reader. A tenant
// never has all places, and while tenants wait they are served one after the
// other, whoever has more readers. So a tenant's readers wait for one read of
// each other tenant at most, and not for all of its readers.
type turns struct {
	mu      sync.Mutex
	free    int            // places
	most    int            // places for one tenant
	running map[string]int // places by tenant
	waiting map[string][]chan struct{}
	order   []string // the tenants in waiting, the next one first
}

func newTurns(places, most int) *turns {
	return &turns{free: places, most: most, running: map[string]int{}, waiting: map[string][]chan struct{}{}}
}

// take waits for a place. Without an error, the caller gives it back with give.
func (t *turns) take(ctx context.Context, tenant string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	mine := make(chan struct{})
	t.mu.Lock()
	if len(t.waiting[tenant]) == 0 {
		t.order = append(t.order, tenant)
	}
	t.waiting[tenant] = append(t.waiting[tenant], mine)
	t.next()
	t.mu.Unlock()
	select {
	case <-mine:
		return nil
	case <-ctx.Done():
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if i := slices.Index(t.waiting[tenant], mine); i < 0 {
		t.back(tenant) // it came at the same moment
	} else if t.waiting[tenant] = slices.Delete(t.waiting[tenant], i, i+1); len(t.waiting[tenant]) == 0 {
		delete(t.waiting, tenant)
		t.order = slices.DeleteFunc(t.order, func(o string) bool { return o == tenant })
	}
	return ctx.Err()
}

func (t *turns) give(tenant string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.back(tenant)
}

// back frees a place of a tenant. t is locked, as in next.
func (t *turns) back(tenant string) {
	t.free++
	if t.running[tenant]--; t.running[tenant] == 0 {
		delete(t.running, tenant)
	}
	t.next()
}

// next gives the free places to those who wait.
func (t *turns) next() {
	for t.free > 0 {
		i := slices.IndexFunc(t.order, func(tenant string) bool { return t.running[tenant] < t.most })
		if i < 0 {
			return
		}
		tenant := t.order[i]
		t.order = slices.Delete(t.order, i, i+1)
		all := t.waiting[tenant]
		close(all[0])
		if len(all) > 1 {
			t.waiting[tenant] = all[1:]
			t.order = append(t.order, tenant)
		} else {
			delete(t.waiting, tenant)
		}
		t.free--
		t.running[tenant]++
	}
}
