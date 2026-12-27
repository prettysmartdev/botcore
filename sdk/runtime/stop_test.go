package runtime_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func finishing(within time.Duration) func(*runtime.Config) {
	return func(c *runtime.Config) { c.IdleTimeout, c.FinishTimeout = time.Hour, within }
}

// With a time to finish, a runner that stops lets a turn end by itself. It keeps its
// lease meanwhile, takes nothing new, and doesn't keep the threads that are idle.
func TestFinish(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const ttl = 20 * time.Second
		running, finish := make(chan struct{}), make(chan struct{})
		b := &box{run: func(ctx context.Context, th core.ThreadID, turn runtime.Turn) error {
			if th == "idle" {
				return nil
			}
			close(running)
			select {
			case <-finish:
			case <-ctx.Done():
				return ctx.Err()
			}
			_, err := turn.Step(ctx, "k", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
			return err
		}}
		next := on("busy", 1, "b2", longTTL)
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves, End: func(e wire.End) (*wire.Assignment, error) {
			if e.Turn == "b1" {
				return &next, nil
			}
			return nil, nil
		}})
		stop := start(t, s, b, finishing(time.Hour))
		s.Assign(on("idle", 1, "i1", ttl))
		wiretest.Wait(t, "a thread to be idle", func() bool { return len(s.Ends()) == 1 })
		s.Assign(on("busy", 1, "b1", ttl))
		<-running
		stopped := make(chan struct{})
		go func() { defer close(stopped); stop() }()
		wiretest.Wait(t, "the idle thread to go back", func() bool { return slices.Contains(b.noted(), "close idle") })
		time.Sleep(2 * ttl) // for a lease that nobody renews
		select {
		case <-stopped:
			t.Fatal("the runner didn't wait for its turn")
		default:
		}
		close(finish)
		<-stopped
		ends := s.Ends()
		if len(ends) != 2 || ends[1].Turn != "b1" || ends[1].Status != wire.TurnDone {
			t.Errorf("the turns ended as %+v", ends)
		}
		equal(t, "calls of AcceptTurn", len(s.Accepts()), 2)
		for _, save := range s.Saves() {
			if !save.Release || save.Unstarted != "" || save.Stopped != "" {
				t.Errorf("gave a thread up with %+v", save)
			}
		}
		equal(t, "saves", len(s.Saves()), 2)
	})
}

// A turn that is told to stop goes back as one that was stopped. One that had not begun
// goes back as that, although others may still finish.
func TestStoppedTurnIsHandedBack(t *testing.T) {
	bubble(t, func(t *testing.T) {
		for _, within := range []time.Duration{0, 200 * time.Millisecond} {
			running := make(chan struct{})
			b := &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
				close(running)
				<-ctx.Done()
				return ctx.Err()
			}}
			s := wiretest.InMemory(wiretest.Hooks{})
			stop := start(t, s, b, finishing(within))
			s.Assign(on("th", 1, "t1", longTTL))
			<-running
			began := time.Now()
			stop()
			if took := time.Since(began); took < within {
				t.Errorf("the turn had %v; want %v", took, within)
			}
			equal(t, "ends", len(s.Ends()), 0)
			equal(t, "saves", s.Saves(), []wire.Save{{Refs: map[string]string{"snap": "th"}, Release: true, Stopped: "t1"}})
		}

		opening, opened := make(chan struct{}), make(chan struct{})
		b := &box{open: func(context.Context, runtime.Thread) error {
			close(opening)
			<-opened
			return nil
		}}
		s := wiretest.InMemory(wiretest.Hooks{})
		stop := start(t, s, b, finishing(time.Hour))
		s.Assign(on("th", 1, "t1", longTTL))
		<-opening
		time.AfterFunc(100*time.Millisecond, func() { close(opened) })
		stop()
		if saves := s.Saves(); len(saves) != 1 || saves[0].Unstarted != "t1" || saves[0].Stopped != "" {
			t.Errorf("saves %+v; want one that hands t1 back as never begun", saves)
		}
		if slices.Contains(b.noted(), "run t1") {
			t.Error("a turn began after the stop")
		}
	})
}

// A turn that fails or is cancelled ends as that, and one that lost its lease isn't
// handed back at all. None of them may be said to have been stopped.
func TestOnlyStoppedTurnsAreCalledThat(t *testing.T) {
	bubble(t, func(t *testing.T) {
		running, fail := make(chan struct{}), make(chan struct{})
		b := &box{run: func(context.Context, core.ThreadID, runtime.Turn) error {
			close(running)
			<-fail
			return errors.New("the model didn't answer")
		}}
		s := wiretest.InMemory(wiretest.Hooks{})
		stop := start(t, s, b, finishing(time.Hour))
		s.Assign(on("th", 1, "t1", longTTL))
		<-running
		time.AfterFunc(100*time.Millisecond, func() { close(fail) }) // while the runner stops
		stop()
		if ends := s.Ends(); len(ends) != 1 || ends[0].Status != wire.TurnFailed {
			t.Errorf("the turns ended as %+v; want one that failed", ends)
		}
		equal(t, "saves", s.Saves(), []wire.Save{{Refs: map[string]string{"snap": "th"}, Release: true}})

		running = make(chan struct{})
		b = &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
			close(running)
			<-ctx.Done()
			return ctx.Err()
		}}
		var gone atomic.Bool
		s = wiretest.InMemory(wiretest.Hooks{Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
			return []wire.LeaseState{{Thread: l[0].Thread, Lost: gone.Load()}}, nil
		}})
		stop = start(t, s, b, finishing(time.Hour))
		s.Assign(on("th", 1, "t1", longTTL))
		<-running
		gone.Store(true)
		stop() // the turn has an hour, and ends with the lease
		equal(t, "ends of a turn that lost its lease", len(s.Ends()), 0)
		equal(t, "saves of a turn that lost its lease", len(s.Saves()), 0)
	})
	bubble(t, func(t *testing.T) {
		running := make(chan struct{})
		b := &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
			close(running)
			<-ctx.Done()
			return ctx.Err()
		}}
		s := wiretest.InMemory(wiretest.Hooks{})
		stop := start(t, s, b, finishing(time.Hour))
		s.Assign(on("th", 1, "t1", longTTL))
		<-running
		s.Send(wiretest.Notice{Cancel: &wiretest.Cancel{Thread: "th", Turn: "t1"}})
		wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
		stop()
		equal(t, "saves", s.Saves(), []wire.Save{{Refs: map[string]string{"snap": "th"}, Release: true}})
	})
}
