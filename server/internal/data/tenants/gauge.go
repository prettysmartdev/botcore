// Package tenants keeps tenants near their limit on unfinished turns without a
// lock and without a count for each submit.
package tenants

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// A count is used for this long, and for nearFor if the tenant has more than
	// half of what it may.
	useFor  = time.Second
	nearFor = 100 * time.Millisecond
	// While somebody counts again, or if that fails, an old count will do for
	// this long.
	oldFor = 5 * time.Second
	// An admission may not be stored yet when a count begins this soon after it.
	settling = 100 * time.Millisecond
	markGap  = settling / 10
	// A tenant that nobody asks about for keepFor is forgotten, and no more than
	// mostTenants are kept.
	keepFor     = time.Minute
	mostTenants = 10000
)

// Gauge knows about how much unfinished work each tenant has: what the last count
// found, and what was admitted here since. It is a cache, so an empty one decides
// the same after one count.
//
// It is back-pressure and no quota. What others admit between two counts isn't
// known here, so a tenant can get past its limit by that. What is admitted here
// can count twice until the next count, never not at all, if it is stored within
// a tenth of a second.
type Gauge struct {
	most int

	mu    sync.Mutex
	all   map[string]*tenant
	swept time.Time
}

type tenant struct {
	known    bool
	count    int       // what the last count found
	began    time.Time // when that count did
	base     int       // admitted, when it began
	admitted int       // ever
	marks    []mark    // of the last moments
	counting bool      // somebody is
	used     time.Time
}

// mark says how much was admitted before a point in time.
type mark struct {
	at       time.Time
	admitted int
}

// New returns a gauge for a limit of at least 1.
func New(most int) *Gauge { return &Gauge{most: most, all: map[string]*tenant{}} }

// Room admits one more turn of the tenant, or is model.ErrBusy. It is a
// store.Submission's Room. It waits for nobody, because its caller can be in a
// transaction that others wait for: at most, it counts.
func (g *Gauge) Room(ctx context.Context, name string, count store.CountTenant) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	t := g.tenant(name, now)
	fresh := useFor
	if t.value() > g.most/2 {
		fresh = nearFor
	}
	if t.counting {
		fresh = oldFor
	}
	if !t.known || now.Sub(t.began) >= fresh {
		if err := g.recount(ctx, t, now, count); err != nil {
			if !t.known || time.Since(t.began) >= oldFor {
				return err
			}
		}
	}
	if t.value() >= g.most {
		return fmt.Errorf("%w: the tenant already has as many turns that have not ended as it may, which is %d", model.ErrBusy, g.most)
	}
	t.admit(time.Now())
	return nil
}

// recount asks the database, with g unlocked meanwhile.
func (g *Gauge) recount(ctx context.Context, t *tenant, began time.Time, count store.CountTenant) error {
	before, base, recent := t.value(), t.admitted, t.recent(began)
	n, err := func() (int, error) {
		if !t.counting {
			t.counting = true
			defer func() { t.counting = false }()
		}
		g.mu.Unlock()
		defer g.mu.Lock()
		return count(ctx, g.most+1)
	}()
	if err != nil {
		return err
	}
	if t.known && !began.After(t.began) {
		return nil // somebody else's is newer
	}
	if n < before {
		// Turns have ended, or what was admitted last isn't stored yet.
		n = min(before, n+recent)
	}
	t.known, t.count, t.began, t.base = true, n, began, base
	return nil
}

func (t *tenant) value() int { return t.count + t.admitted - t.base }

func (t *tenant) admit(now time.Time) {
	if n := len(t.marks); n == 0 || now.Sub(t.marks[n-1].at) >= markGap {
		for len(t.marks) > 0 && now.Sub(t.marks[0].at) > settling+markGap {
			t.marks = t.marks[1:]
		}
		t.marks = append(t.marks, mark{now, t.admitted})
	}
	t.admitted++
}

// recent is how much was admitted in the last moments, or a little more.
func (t *tenant) recent(now time.Time) int {
	for _, m := range t.marks {
		if now.Sub(m.at) <= settling+markGap {
			return t.admitted - m.admitted
		}
	}
	return 0
}

// tenant finds or makes the one with the name.
func (g *Gauge) tenant(name string, now time.Time) *tenant {
	if now.Sub(g.swept) >= keepFor {
		g.swept = now
		maps.DeleteFunc(g.all, func(_ string, t *tenant) bool { return now.Sub(t.used) >= keepFor })
	}
	t := g.all[name]
	if t == nil {
		for other := range g.all {
			if len(g.all) < mostTenants {
				break
			}
			delete(g.all, other) // any one: it costs a count
		}
		t = &tenant{}
		g.all[name] = t
	}
	t.used = now
	return t
}
