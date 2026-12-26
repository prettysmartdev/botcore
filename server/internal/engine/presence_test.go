package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// listed is what the list of runners has, as "owner".
func (r *rig) listed() (out []string) {
	r.Helper()
	// Not the engine's store: one of these tests breaks it.
	all, err := r.db.Store.ConnectedRunners(context.Background(), "", 100)
	r.ok(err)
	for _, c := range all {
		out = append(out, c.Owner)
	}
	return out
}

func (r *rig) lists(what string, want ...string) {
	r.Helper()
	await.Until(r, what, func() bool { return slices.Equal(r.listed(), want) })
}

func TestRunnersAreListed(t *testing.T) {
	r := newRig(t, nil)
	a := r.connect("a", "echo", "v1", 2)
	b := r.connect("b", "echo", "v2", 1)
	r.lists("both runners", "a", "b")
	all, err := r.db.Store.ConnectedRunners(r.ctx, "", 100)
	r.ok(err)
	if one := all[0]; one.Name != "a" || one.MaxTurns != 2 || one.Instance == "" || one.Tenants != nil ||
		!slices.Equal(one.Runtimes, []model.OfferedRuntime{{Name: "echo", Version: "v1", Replay: true, Park: true}}) {
		t.Errorf("the list has %+v", one)
	}
	b.remove()
	r.lists("one to leave", "a")

	// The runner dials in again before botcore sees that the old stream is dead.
	again := r.connect("a", "echo", "v3", 2)
	a.remove()
	await.Until(r, "the new connection", func() bool {
		all, err := r.db.Store.ConnectedRunners(r.ctx, "", 100)
		r.ok(err)
		return len(all) == 1 && all[0].Runtimes[0].Version == "v3"
	})
	_ = again

	// An instance that stops leaves none behind.
	r.stop()
	<-r.ended
	if left := r.listed(); len(left) != 0 {
		t.Errorf("a stopped instance leaves %v in the list", left)
	}
}

func TestRunnersOfAllInstancesAreListed(t *testing.T) {
	a, b, _ := two(t)
	first := a.connect("a", "echo", "v1", 1)
	b.connect("b", "echo", "v1", 1)
	for _, r := range []*rig{a, b} {
		r.lists("the runners of both", "a", "b")
	}
	// It moves to the other instance, and the first one notices late.
	b.connect("a", "echo", "v2", 1)
	moved := func() bool {
		all, err := a.db.Store.ConnectedRunners(a.ctx, "", 100)
		a.ok(err)
		return len(all) == 2 && all[0].Runtimes[0].Version == "v2"
	}
	await.Until(a, "the runner at its new instance", moved)
	first.remove()
	third := a.connect("c", "echo", "v1", 1) // written after the old connection was taken out
	a.lists("a third one", "a", "b", "c")
	third.remove()
	a.lists("the two again", "a", "b")
	if !moved() {
		t.Error("the instance that the runner left took its new connection out of the list")
	}
}

// absent is a store on which nothing about connected runners works.
type absent struct {
	store.Store
	broken atomic.Bool
	hangs  bool
	tries  atomic.Int64
}

func (s *absent) PutRunners(ctx context.Context, runners []store.RunnerSeen) error {
	s.tries.Add(1)
	if s.broken.Load() {
		if s.hangs {
			<-ctx.Done()
		}
		return errors.New("the runners can't be written")
	}
	return s.Store.PutRunners(ctx, runners)
}

func (s *absent) PurgeRunners(context.Context) error { return errors.New("no purge") }

// Runners get their turns as ever while they can't be written down.
func TestPresenceIsBesideTheWork(t *testing.T) {
	for name, hangs := range map[string]bool{"fails": false, "hangs": true} {
		t.Run(name, func(t *testing.T) {
			var st *absent
			r := newRigOn(t, func(*engine.Options) {}, func(s store.Store) store.Store {
				st = &absent{Store: s, hangs: hangs}
				st.broken.Store(true)
				return st
			})
			w := r.connect("w", "echo", "v1", 1)
			await.Until(r, "a try to write it down", func() bool { return st.tries.Load() > 0 })
			for range 3 {
				r.submit("echo")
				w.finish(w.assignment())
			}
			if got := r.listed(); len(got) != 0 {
				t.Errorf("the list has %v", got)
			}
			if !hangs {
				// What was missed is made up for with the next write.
				st.broken.Store(false)
				r.connect("x", "echo", "v1", 1)
				r.lists("both", "w", "x")
			}
		})
	}
}
