// Package dispatch knows the runners connected to this instance and
// matches ready threads to them. Its list of runners is a cache: the
// store decides who owns a thread and how many each runner holds.
package dispatch

import (
	"context"
	"math/rand/v2"
	"sync"

	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// Work is something to send to a runner. Exactly one field is set.
type Work struct {
	Assignment *turn.Assignment
	Cancel     *Cancel
}

// Cancel says a running turn was cancelled.
type Cancel struct {
	Thread string
	Turn   string
}

// RunnerConn sends work to one connected runner. The frontend that holds
// the runner's stream implements it. Send never blocks: if the runner is
// not taking messages, it fails.
type RunnerConn interface {
	Send(ctx context.Context, w Work) error
}

// Runner is one connected runner.
type Runner struct {
	ID       string
	Runtimes map[string]turn.Runtime
	MaxTurns int
	Conn     RunnerConn
	// Drop ends the runner's stream. A runner that is alive dials in
	// again.
	Drop func()

	// Claiming serialises this instance's claims for the runner, so two of
	// them don't both see the last free slot.
	Claiming sync.Mutex
}

// Registry is the set of runners connected to this instance.
type Registry struct {
	mu      sync.Mutex
	runners map[*Runner]struct{}
}

// NewRegistry builds an empty registry.
func NewRegistry() *Registry {
	return &Registry{runners: map[*Runner]struct{}{}}
}

// Add registers a runner until the returned function is called. A runner
// id has one connection here: an earlier one under the same id is a
// stream the runner gave up on, so it is dropped.
func (r *Registry) Add(rn *Runner) (remove func()) {
	r.mu.Lock()
	for old := range r.runners {
		if old.ID == rn.ID {
			delete(r.runners, old)
			old.drop()
		}
	}
	r.runners[rn] = struct{}{}
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.runners, rn)
		r.mu.Unlock()
	}
}

// For lists the runners that offer a runtime, at the given version if one
// is named, in random order.
func (r *Registry) For(runtime, version string) []*Runner {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Runner
	for rn := range r.runners {
		if rt, ok := rn.Runtimes[runtime]; ok && (version == "" || rt.Version == version) {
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

// DropID forgets a runner id and ends its stream. It is for a runner that
// has stopped answering: one that is alive dials in again.
func (r *Registry) DropID(id string) {
	r.mu.Lock()
	for rn := range r.runners {
		if rn.ID == id {
			delete(r.runners, rn)
			rn.drop()
		}
	}
	r.mu.Unlock()
}

func (rn *Runner) drop() {
	if rn.Drop != nil {
		rn.Drop()
	}
}
