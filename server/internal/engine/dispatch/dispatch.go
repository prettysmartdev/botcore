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
// the runner's stream implements it. Send must not block for long.
type RunnerConn interface {
	Send(ctx context.Context, w Work) error
}

// Runner is one connected runner.
type Runner struct {
	ID       string
	Runtimes map[string]turn.Runtime
	MaxTurns int
	Conn     RunnerConn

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

// Add registers a runner until the returned function is called.
func (r *Registry) Add(rn *Runner) (remove func()) {
	r.mu.Lock()
	r.runners[rn] = struct{}{}
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.runners, rn)
		r.mu.Unlock()
	}
}

// Runtimes lists the runtimes the connected runners offer.
func (r *Registry) Runtimes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for rn := range r.runners {
		for name := range rn.Runtimes {
			if !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
	}
	return out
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

// ByID lists the connections of a runner id. A runner that reconnected
// may briefly have two.
func (r *Registry) ByID(id string) []*Runner {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Runner
	for rn := range r.runners {
		if rn.ID == id {
			out = append(out, rn)
		}
	}
	return out
}
