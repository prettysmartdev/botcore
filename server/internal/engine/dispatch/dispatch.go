// Package dispatch knows the runners connected to this instance and
// matches ready threads to them. Its list of runners is a cache: the
// store decides who owns a thread and how many each runner holds.
package dispatch

import (
	"context"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// Work is something to send to a runner. Exactly one field is set.
type Work struct {
	Offer   *turn.Offer
	Cancel  *Cancel
	Wake    *Wake
	Deleted *model.Deletion
}

// Cancel says a running turn was cancelled.
type Cancel struct {
	Thread string
	Turn   string
}

// Wake says a thread the runner holds between turns has a turn to run.
type Wake struct{ Thread string }

// RunnerConn sends work to one connected runner. The frontend that holds
// the runner's stream implements it. Send never blocks: if the runner is
// not taking messages, it fails. A Send that failed sent nothing. If the stream
// ends with an offer that the runner may not have got, the frontend withdraws
// it.
type RunnerConn interface {
	Send(ctx context.Context, w Work) error
}

// Runner is one connected runner.
type Runner struct {
	ID       string
	Runtimes map[string]turn.Runtime
	// Tenants are those whose threads the runner may have. Nil means all. The
	// runner gets nothing about any other: no turn, no wake and no deletion.
	Tenants  []string
	MaxTurns int
	Conn     RunnerConn
	// Name is the id that the runner chose, Token the id of its token and Protocol
	// the version that it speaks. They are for the list of runners only.
	Name, Token, Protocol string
	// Drop ends the runner's stream. A runner that is alive dials in
	// again.
	Drop func()

	// Claiming serialises this instance's claims for the runner, so two of
	// them don't both see the last free slot.
	Claiming sync.Mutex

	// connected is when this connection began. known is since when the runner
	// has been here, apart from short times without a connection.
	connected, known time.Time
}

// Connected is when this connection began.
func (rn *Runner) Connected() time.Time { return rn.connected }

// Known is since when the runner has been connected here. A time without a
// connection that was short doesn't count.
func (rn *Runner) Known() time.Time { return rn.known }

// Registry is the set of runners connected to this instance.
type Registry struct {
	mu      sync.Mutex
	runners map[*Runner]struct{}
	keep    time.Duration
	left    map[string]left // by runner id
}

// left is a runner whose connection has ended.
type left struct{ known, at time.Time }

// NewRegistry builds an empty registry. A runner that comes back within keep has
// not been away.
func NewRegistry(keep time.Duration) *Registry {
	return &Registry{runners: map[*Runner]struct{}{}, keep: keep, left: map[string]left{}}
}

// Add registers a runner until the returned function is called. A runner
// id has one connection here: an earlier one under the same id is a
// stream the runner gave up on, so it is dropped.
func (r *Registry) Add(rn *Runner) (remove func()) {
	r.mu.Lock()
	for old := range r.runners {
		if old.ID == rn.ID {
			r.removeLocked(old)
			old.drop()
		}
	}
	now := time.Now()
	maps.DeleteFunc(r.left, func(_ string, l left) bool { return now.Sub(l.at) > r.keep })
	rn.connected, rn.known = now, now
	if l, ok := r.left[rn.ID]; ok {
		rn.known = l.known
		delete(r.left, rn.ID)
	}
	r.runners[rn] = struct{}{}
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		r.removeLocked(rn)
		r.mu.Unlock()
	}
}

func (r *Registry) removeLocked(rn *Runner) {
	if _, ok := r.runners[rn]; ok {
		delete(r.runners, rn)
		r.left[rn.ID] = left{rn.known, time.Now()}
	}
}

// For lists the runners that offer a runtime to a tenant, at the given version
// if one is named, in random order.
func (r *Registry) For(runtime, version, tenant string) []*Runner {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Runner
	for rn := range r.runners {
		if rt, ok := rn.Runtimes[runtime]; ok && (version == "" || rt.Version == version) &&
			(rn.Tenants == nil || slices.Contains(rn.Tenants, tenant)) {
			out = append(out, rn)
		}
	}
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// ByID finds the connection of a runner id. Nil if it has none here.
func (r *Registry) ByID(id string) *Runner {
	r.mu.Lock()
	defer r.mu.Unlock()
	for rn := range r.runners {
		if rn.ID == id {
			return rn
		}
	}
	return nil
}

// All lists the connected runners.
func (r *Registry) All() []*Runner {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Runner, 0, len(r.runners))
	for rn := range r.runners {
		out = append(out, rn)
	}
	return out
}

// IDs lists the ids of the connected runners.
func (r *Registry) IDs() []string {
	var out []string
	for _, rn := range r.All() {
		out = append(out, rn.ID)
	}
	return out
}

// Offers lists what the runner can run, and for whom.
func (rn *Runner) Offers() []store.RuntimeVersion {
	tenants := rn.Tenants
	if tenants == nil {
		tenants = []string{""} // everyone's
	}
	var out []store.RuntimeVersion
	for name, rt := range rn.Runtimes {
		for _, tenant := range tenants {
			out = append(out, store.RuntimeVersion{Name: name, Version: rt.Version, Tenant: tenant})
		}
	}
	return out
}

// Drop forgets one connection of a runner and ends its stream. If the runner
// has dialed in again since, that connection stays. A runner that is alive dials
// in again.
func (r *Registry) Drop(rn *Runner) {
	r.mu.Lock()
	if _, ok := r.runners[rn]; ok {
		r.removeLocked(rn)
		rn.drop()
	}
	r.mu.Unlock()
}

func (rn *Runner) drop() {
	if rn.Drop != nil {
		rn.Drop()
	}
}
