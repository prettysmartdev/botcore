// Package scaling decides how many pods a pool of runners has.
package scaling

import (
	"time"
)

// Load is what waits and runs for the runtimes of a pool.
type Load struct {
	// Ready are the threads with a turn that waits for a runner, and Running those with
	// one that a runner has.
	Ready, Running int64
	// Oldest is how long the first of them has waited.
	Oldest time.Duration
}

// Add puts the load of two runtimes together.
func (l Load) Add(m Load) Load {
	return Load{Ready: l.Ready + m.Ready, Running: l.Running + m.Running, Oldest: max(l.Oldest, m.Oldest)}
}

// Policy is what a pool asks for.
type Policy struct {
	Min, Max int32
	// Slots is how many threads a pod holds.
	Slots int32
	// MaxWait is how long a turn may wait before there are more pods than the number of
	// turns needs. 0 is for ever.
	MaxWait time.Duration
	// Down is how long fewer pods have to be enough before there are fewer.
	Down time.Duration
}

// Window remembers that fewer pods would do. It is in the status of the pool, so an
// operator that starts again goes on with it.
type Window struct {
	// Since is when that began. Zero is not at all.
	Since time.Time
	// To is the most pods that were needed at any moment since.
	To int32
}

// Needs is how many pods the load needs, within the bounds.
//
// All turns of the pool's runtimes count, also if another pool serves the same runtime:
// nobody can tell which of the two a turn fits, for example because of its tenant. So
// pools that share a runtime can have more pods than they need together, and never too
// few.
func (p Policy) Needs(l Load) int32 {
	slots := int64(max(p.Slots, 1))
	n := (l.Ready + l.Running + slots - 1) / slots
	if p.MaxWait > 0 && l.Ready > 0 {
		// There were enough slots by the numbers, and still a turn waits. It goes by
		// nothing but the load, so that it can't climb by itself, and not further than twice
		// as many, because the turn may be one that no pod of this pool can take.
		n += min(int64(l.Oldest/p.MaxWait), n)
	}
	return p.bound(int32(min(n, int64(p.Max))))
}

func (p Policy) bound(n int32) int32 { return max(min(n, p.Max), p.Min) }

// Decide says how many pods there should be, from how many there are. A nil load means
// that nobody knows, for example because botcore can't be reached. Then the pods stay:
// taking them away could stop a turn for nothing.
func (p Policy) Decide(now time.Time, current int32, l *Load, w Window) (int32, Window) {
	inside := p.bound(current)
	if inside < current {
		// The most that the pool may have was lowered. Nothing has to be waited for.
		return inside, Window{}
	}
	if l == nil {
		return inside, Window{}
	}
	needs := p.Needs(*l)
	if needs >= inside {
		return needs, Window{}
	}
	if w.Since.IsZero() || w.Since.After(now) {
		w = Window{Since: now, To: needs}
	}
	w.To = max(w.To, needs)
	if now.Sub(w.Since) < p.Down {
		return inside, w
	}
	return w.To, Window{}
}
