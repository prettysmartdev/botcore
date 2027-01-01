package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// box is a runtime that writes down what happens to it, with what the runner
// saves, in one list. The hooks are optional.
type box struct {
	open    func(ctx context.Context, th runtime.Thread) error
	run     func(ctx context.Context, th core.ThreadID, t runtime.Turn) error
	pause   func(ctx context.Context) (map[string]string, error)
	deleted func(ctx context.Context, th runtime.Thread) error

	mu    sync.Mutex
	calls []string
}

func (b *box) note(call string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, call)
}

func (b *box) noted() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.calls)
}

// saves is a hook that notes each SaveRefs.
func (b *box) saves(l wire.Lease, s wire.Save) error {
	b.note(fmt.Sprintf("save %s %v release=%v", l.Thread, s.Refs, s.Release))
	return nil
}

func (b *box) Name() string    { return "agent" }
func (b *box) Version() string { return "v7" }
func (b *box) Capabilities() runtime.Capabilities {
	return runtime.Capabilities{Replay: true, Steer: true}
}

func (b *box) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	b.note("open " + string(th.ID))
	if b.open != nil {
		if err := b.open(ctx, th); err != nil {
			return nil, err
		}
	}
	return &boxSession{b, th.ID, ctx}, nil
}

func (b *box) Deleted(ctx context.Context, th runtime.Thread) error {
	b.note("deleted " + string(th.ID))
	if b.deleted != nil {
		return b.deleted(ctx, th)
	}
	return nil
}

type boxSession struct {
	b   *box
	th  core.ThreadID
	ctx context.Context // the one from Open
}

func (s *boxSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	s.b.note("run " + string(t.ID()))
	if s.b.run != nil {
		return s.b.run(ctx, s.th, t)
	}
	return nil
}

func (s *boxSession) Pause(ctx context.Context) (map[string]string, error) {
	s.b.note("pause " + string(s.th))
	defer func() {
		if errors.Is(context.Cause(ctx), core.ErrLeaseLost) {
			// Both contexts end with the lease, one after the other and in no order.
			<-s.ctx.Done()
		}
		if s.ctx.Err() != nil {
			s.b.note("the context from Open ended early")
		}
	}()
	if s.b.pause != nil {
		return s.b.pause(ctx)
	}
	return map[string]string{"snap": string(s.th)}, nil
}

func (s *boxSession) Close() error { s.b.note("close " + string(s.th)); return nil }

// on is the assignment of a turn on a thread.
func on(th core.ThreadID, epoch int64, turn core.TurnID, ttl time.Duration) wire.Assignment {
	a := assignment(turn, ttl)
	a.Lease.Thread, a.Lease.Epoch, a.Thread.ID = th, epoch, th
	return a
}

// warm keeps idle threads for as long as the test runs.
func warm(c *runtime.Config) { c.IdleTimeout = time.Hour }

func (b *box) await(t *testing.T, want ...string) {
	t.Helper()
	wiretest.Wait(t, "the last call", func() bool { return len(b.noted()) >= len(want) })
	equal(t, "calls", b.noted(), want)
}

func TestWarmThread(t *testing.T) {
	b := &box{}
	// What the calls of NextTurn return, one after the other.
	answers := make(chan func() (*wire.Assignment, error), 1)
	s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Next: func() (*wire.Assignment, error) {
		return (<-answers)()
	}})
	stop := start(t, s, b, warm)
	s.Assign(on("th", 4, "t1", longTTL))
	wiretest.Wait(t, "the first turn to end", func() bool { return len(s.Ends()) == 1 })

	wake := func(a *wire.Assignment, err error) {
		answers <- func() (*wire.Assignment, error) { return a, err }
		n := len(s.Nexts())
		s.Send(wiretest.Notice{Wake: "th"})
		wiretest.Wait(t, "NextTurn", func() bool { return len(s.Nexts()) == n+1 })
	}
	s.Send(wiretest.Notice{Wake: "a thread it doesn't hold"})
	wake(nil, nil)
	wake(nil, core.ErrInternal)
	// It asks again without another wake.
	next := on("th", 4, "t2", longTTL)
	answers <- func() (*wire.Assignment, error) { return &next, nil }
	wiretest.Wait(t, "the second turn to end", func() bool { return len(s.Ends()) == 2 })
	b.await(t, "open th", "run t1", "run t2")
	wake(nil, nil)
	rt := wire.RuntimeInfo{Version: "v7", Replay: true, Steer: true}
	equal(t, "calls of NextTurn", s.Nexts(), []wire.RuntimeInfo{rt, rt, rt, rt})
	equal(t, "accepts", s.Accepts(), []wiretest.Accept{
		{Lease: next.Lease, Turn: "t1", Runtime: rt}, {Lease: next.Lease, Turn: "t2", Runtime: rt},
	})

	stop()
	b.await(t, "open th", "run t1", "run t2", "pause th", "save th map[snap:th] release=true", "close th")
}

func TestWakeByHeartbeat(t *testing.T) {
	bubble(t, func(t *testing.T) {
		b := &box{}
		s := wiretest.InMemory(wiretest.Hooks{
			Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
				return []wire.LeaseState{{Thread: l[0].Thread, Waiting: true}}, nil
			},
			Next: func() (*wire.Assignment, error) {
				next := on("th", 4, "t2", longTTL)
				return &next, nil
			},
		})
		start(t, s, b, warm)
		s.Assign(on("th", 4, "t1", longTTL))
		wiretest.Wait(t, "the second turn to end", func() bool { return len(s.Ends()) >= 2 })
		equal(t, "calls", b.noted()[:3], []string{"open th", "run t1", "run t2"})
	})
}

// The runner goes on accepting for as long as nobody else has the thread, also
// when the offer has run out long ago. Nothing runs meanwhile, so nothing is
// stopped.
func TestAcceptOutlastsTheOffer(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const ttl = 15 * time.Second
		b := &box{}
		var away atomic.Bool
		away.Store(true)
		s := wiretest.InMemory(wiretest.Hooks{
			SaveRefs: b.saves,
			Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
				if away.Load() {
					return nil, wiretest.ErrUnreachable
				}
				return []wire.LeaseState{{Thread: l[0].Thread}}, nil
			},
			Accept: func(a wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
				if away.Load() {
					return nil, nil, wiretest.ErrUnreachable
				}
				as := on("th", 4, a.Turn, longTTL)
				return &as, nil, nil
			},
		})
		start(t, s, b, warm)
		s.Assign(on("th", 4, "t1", ttl))
		began := time.Now()
		wiretest.Wait(t, "three leases and three refused tries", func() bool {
			return time.Since(began) > 3*ttl && s.Calls("AcceptTurn") >= 3
		})
		equal(t, "calls while botcore is away", b.noted(), []string(nil))
		away.Store(false)
		b.await(t, "open th", "run t1")
		wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
	})
}

// What a runner is told instead of the turn that it wants to accept.
func TestAcceptedNothing(t *testing.T) {
	t.Run("another turn", func(t *testing.T) {
		b := &box{}
		var s *wiretest.Server
		s = wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Accept: func(a wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
			if a.Turn == "t1" {
				return nil, &wire.Offer{Lease: a.Lease, Turn: "t2", Runtime: "agent", TTL: longTTL}, nil
			}
			as := on("th", 4, a.Turn, longTTL)
			return &as, nil, nil
		}})
		start(t, s, b, warm)
		s.Assign(on("th", 4, "t1", longTTL))
		b.await(t, "open th", "run t2")
	})
	t.Run("no turn", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Accept: func(wiretest.Accept) (*wire.Assignment, *wire.Offer, error) { return nil, nil, nil }})
		start(t, s, b, warm)
		s.Assign(on("th", 4, "t1", longTTL))
		b.await(t, "save th map[] release=true") // without an instance, there is nothing to keep
		equal(t, "saves", s.Saves(), []wire.Save{{Release: true}})
	})
	t.Run("no turn for a warm thread", func(t *testing.T) {
		b := &box{}
		next := on("th", 4, "t2", longTTL)
		s := wiretest.New(t, wiretest.Hooks{
			SaveRefs: b.saves,
			End:      func(wire.End) (*wire.Assignment, error) { return &next, nil },
			Accept: func(a wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
				if a.Turn == "t2" {
					return nil, nil, nil
				}
				as := on("th", 4, a.Turn, longTTL)
				return &as, nil, nil
			},
		})
		stop := start(t, s, b, warm)
		s.Assign(on("th", 4, "t1", longTTL))
		wiretest.Wait(t, "both accepts", func() bool { return len(s.Accepts()) == 2 })
		s.Send(wiretest.Notice{Wake: "th"}) // it is still there to be woken
		wiretest.Wait(t, "NextTurn", func() bool { return len(s.Nexts()) > 0 })
		stop()
		b.await(t, "open th", "run t1", "pause th", "save th map[snap:th] release=true", "close th")
	})
	t.Run("the lease is lost", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{Accept: func(wiretest.Accept) (*wire.Assignment, *wire.Offer, error) { return nil, nil, core.ErrLeaseLost }})
		// A stop before the answer is there would rightly give the turn back, so
		// the stop waits until the runner has the answer: it logs that.
		told := make(chan struct{})
		stop := start(t, s, b, warm, func(c *runtime.Config) {
			c.Logger = slog.New(tell{"the offered turn is not this runner's any more", sync.OnceFunc(func() { close(told) })})
		})
		s.Assign(on("th", 4, "t1", longTTL))
		select {
		case <-told:
		case <-time.After(10 * time.Second):
			t.Fatal("the runner never said that the turn is not its own")
		}
		stop()
		equal(t, "calls", b.noted(), []string(nil))
		equal(t, "saves", len(s.Saves()), 0)
	})
}

// The notice of a cancel can overtake the answer to AcceptTurn.
func TestCancelWhileAccepting(t *testing.T) {
	b := &box{}
	accepting, answer := make(chan struct{}), make(chan struct{})
	s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Accept: func(a wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
		close(accepting)
		<-answer
		as := on("th", 4, a.Turn, longTTL)
		return &as, nil, nil
	}})
	start(t, s, b)
	s.Assign(on("th", 4, "t1", longTTL))
	<-accepting
	s.Cancel("th", "t1")
	// The runner handles what the stream brings in order, so once it has asked for
	// this one, it knows of the cancel.
	s.Send(wiretest.Notice{Deleted: &wire.Deletion{ID: 7, Take: "a", Thread: "other", Runtime: "agent"}})
	wiretest.Wait(t, "the deletion", func() bool { return len(s.Confirmed()) == 1 })
	close(answer)
	wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == 1 })
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "t1", Status: wire.TurnCancelled}})
	// Saves records entry into the server before the SaveRefs hook has run.
	// Wait for the hook too before inspecting its ordered calls.
	b.await(t, "deleted other", "save th map[] release=true") // it wasn't even opened
}

// A thread that comes back to the runner while its last instance still closes
// waits for that.
func TestReclaimedThreadWaitsForItsOldInstance(t *testing.T) {
	bubble(t, func(t *testing.T) {
		replaced, release := make(chan struct{}), make(chan struct{})
		b := &box{run: func(ctx context.Context, _ core.ThreadID, tn runtime.Turn) error {
			if tn.ID() == "t1" {
				<-ctx.Done()
				close(replaced)
				<-release
			}
			return nil
		}}
		s := wiretest.InMemory(wiretest.Hooks{})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1")
		s.Assign(on("th", 2, "t2", longTTL))
		<-replaced
		synctest.Wait() // an Open that doesn't wait would have come by now
		b.await(t, "open th", "run t1")
		close(release)
		wiretest.Wait(t, "the second turn to end", func() bool { return len(s.Ends()) == 1 })
		b.await(t, "open th", "run t1", "close th", "open th", "run t2")
	})
}

func TestIdleTimeout(t *testing.T) {
	for name, timeout := range map[string]time.Duration{"after a while": 10 * time.Millisecond, "at once": -1} {
		t.Run(name, func(t *testing.T) {
			b := &box{}
			s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves})
			start(t, s, b, func(c *runtime.Config) { c.IdleTimeout = timeout })
			s.Assign(on("th", 4, "t1", longTTL))
			b.await(t, "open th", "run t1", "pause th", "save th map[snap:th] release=true", "close th")
		})
	}
}

func TestIdleTimeoutOfZeroIsTheDefault(t *testing.T) {
	b := &box{}
	next := on("th", 4, "t2", longTTL)
	s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Next: func() (*wire.Assignment, error) { return &next, nil }})
	start(t, s, b, func(c *runtime.Config) { c.IdleTimeout = 0 })
	s.Assign(on("th", 4, "t1", longTTL))
	wiretest.Wait(t, "the first turn to end", func() bool { return len(s.Ends()) == 1 })
	s.Send(wiretest.Notice{Wake: "th"})
	wiretest.Wait(t, "the second turn to end", func() bool { return len(s.Ends()) >= 2 })
	// It was still there, and nothing was saved in between.
	equal(t, "the first calls", b.noted()[:3], []string{"open th", "run t1", "run t2"})
}

func TestFullRunnerGivesBackTheLongestIdle(t *testing.T) {
	b := &box{}
	finish := make(chan struct{})
	b.run = func(_ context.Context, th core.ThreadID, _ runtime.Turn) error {
		switch th {
		case "b": // a is idle by the time b is
			wiretest.Wait(t, "a to close", func() bool { return slices.Contains(b.noted(), "close a") })
		case "c":
			<-finish
		}
		return nil
	}
	s := wiretest.New(t, wiretest.Hooks{})
	start(t, s, b, warm, func(c *runtime.Config) { c.MaxThreads = 2 })
	closed := func(want ...string) {
		t.Helper()
		var got []string
		wiretest.Wait(t, "an instance to close", func() bool {
			got = slices.DeleteFunc(b.noted(), func(c string) bool { return !strings.HasPrefix(c, "close") })
			return len(got) >= len(want)
		})
		equal(t, "closed", got, want)
	}

	s.Assign(on("a", 1, "a1", longTTL))
	wiretest.Wait(t, "a's turn to end", func() bool { return len(s.Ends()) == 1 })
	s.Assign(on("b", 1, "b1", longTTL)) // a makes room, and b stays warm
	closed("close a")
	wiretest.Wait(t, "b's turn to end", func() bool { return len(s.Ends()) == 2 })
	s.Assign(on("c", 1, "c1", longTTL)) // b makes room, and c runs
	closed("close a", "close b")
	close(finish)
	wiretest.Wait(t, "c's turn to end", func() bool { return len(s.Ends()) == 3 })
	closed("close a", "close b") // one thread of two slots, so c stays
}

// With one slot, a parent that parks makes room for its child, and the child for
// the parent. The parent's next instance waits until its last one is closed.
func TestOneSlotParentAndChild(t *testing.T) {
	b := &box{}
	release := make(chan struct{})
	first := true
	b.run = func(ctx context.Context, th core.ThreadID, tn runtime.Turn) error {
		if tn.ID() != "p1" {
			return nil
		}
		_, err := tn.Join(ctx, "child")
		if first {
			first = false
			<-release
		}
		return err
	}
	var parked atomic.Bool
	s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, Begin: func(wire.Begin) (wire.Outcome, error) {
		if !parked.Swap(true) {
			return wire.Outcome{Decision: wire.Parked}, nil
		}
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(`[]`)}}, nil
	}})
	start(t, s, b, warm, func(c *runtime.Config) { c.MaxThreads = 1 })
	s.Assign(on("parent", 1, "p1", longTTL))
	wiretest.Wait(t, "the parent to park", func() bool { return len(s.Begins()) == 1 })
	s.Assign(on("child", 1, "c1", longTTL))
	child := []string{"open parent", "run p1", "open child", "run c1", "pause child", "save child map[snap:child] release=true", "close child"}
	b.await(t, child...)

	s.Assign(on("parent", 2, "p1", longTTL))
	close(release)
	b.await(t, append(child, "close parent", "open parent", "run p1",
		"pause parent", "save parent map[snap:parent] release=true", "close parent")...)
}

func TestShutdownPausesEveryThread(t *testing.T) {
	bubble(t, func(t *testing.T) {
		b := &box{}
		running := make(chan struct{})
		b.run = func(ctx context.Context, th core.ThreadID, _ runtime.Turn) error {
			if th != "busy" {
				return nil
			}
			close(running)
			<-ctx.Done()
			b.note("stopped")
			return ctx.Err()
		}
		var opened context.Context
		b.open = func(ctx context.Context, th runtime.Thread) error {
			if th.ID == "busy" {
				opened = ctx
			}
			return nil
		}
		const ttl = 12 * time.Second
		b.pause = func(ctx context.Context) (map[string]string, error) {
			// Longer than the lease lasts by itself.
			if err := wire.Sleep(ctx, ttl+ttl/2); err != nil {
				return nil, err
			}
			return map[string]string{"a": "1"}, nil
		}
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves})
		stop := start(t, s, b, warm)
		s.Assign(on("idle", 1, "i1", ttl))
		wiretest.Wait(t, "a thread to be idle", func() bool { return len(s.Ends()) == 1 })
		s.Assign(on("busy", 1, "b1", ttl))
		<-running
		stop()

		calls := b.noted()
		if slices.Contains(calls, "the context from Open ended early") {
			t.Errorf("calls %q", calls)
		}
		for _, th := range []string{"idle", "busy"} {
			at := func(call string) int { return slices.Index(calls, call) }
			pause, save, closed := at("pause "+th), at("save "+th+" map[a:1] release=true"), at("close "+th)
			if pause < 0 || save < pause || closed < save || (th == "busy" && at("stopped") > pause) {
				t.Errorf("%s: calls %q", th, calls)
			}
		}
		if len(s.Ends()) != 1 {
			t.Errorf("the turn that was stopped was ended: %v", s.Ends())
		}
		if opened.Err() == nil {
			t.Error("the context from Open outlived the instance")
		}
	})
}

// A runner that stops accepts nothing more. A turn that it may have accepted goes
// back to the queue, unless RunTurn was called for it.
func TestUnstartedTurnIsHandedBack(t *testing.T) {
	check := func(t *testing.T, b *box, s *wiretest.Server, want core.TurnID) {
		t.Helper()
		saves := s.Saves()
		if len(saves) != 1 || !saves[0].Release || saves[0].Unstarted != want {
			t.Errorf("saves %+v, want one that hands back %q", saves, want)
		}
		if slices.Contains(b.noted(), "run "+string(want)) {
			t.Errorf("RunTurn was called for the turn: %q", b.noted())
		}
	}
	next := on("th", 1, "t2", longTTL)
	t.Run("not one that was only offered", func(t *testing.T) {
		running := make(chan struct{})
		b := &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
			close(running)
			<-ctx.Done()
			return nil // it was finished all the same
		}}
		s := wiretest.New(t, wiretest.Hooks{End: func(wire.End) (*wire.Assignment, error) { return &next, nil }})
		stop := start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		<-running
		stop()
		check(t, b, s, "")
		equal(t, "calls of AcceptTurn", len(s.Accepts()), 1)
	})
	t.Run("the answer to AcceptTurn is missing", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			b := &box{}
			s := wiretest.InMemory(wiretest.Hooks{Accept: func(wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
				return nil, nil, wiretest.ErrUnreachable
			}})
			// Its release fails too, for longer than the lease lasts. Without it, the turn would
			// count.
			s.FailNext("SaveRefs", core.ErrInternal)
			for range 8 { // with at least 2.7 s of pauses
				s.FailNext("SaveRefs", wiretest.ErrUnreachable)
			}
			stop := start(t, s, b, warm)
			s.Assign(on("th", 1, "t1", 2*time.Second))
			wiretest.Wait(t, "some tries", func() bool { return len(s.Accepts()) > 2 })
			equal(t, "saves so far", len(s.Saves()), 0)
			stop()
			check(t, b, s, "t1")
		})
	})
	t.Run("AcceptTurn is refused", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{Accept: func(wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
			return nil, nil, core.ErrDenied
		}})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		wiretest.Wait(t, "the release", func() bool { return len(s.Saves()) == 1 })
		check(t, b, s, "t1")
	})
	t.Run("while opening", func(t *testing.T) {
		opening := make(chan struct{})
		b := &box{open: func(ctx context.Context, _ runtime.Thread) error {
			close(opening)
			<-ctx.Done()
			return ctx.Err()
		}}
		s := wiretest.New(t, wiretest.Hooks{})
		stop := start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		<-opening
		stop()
		check(t, b, s, "t1")
	})
	t.Run("not one that began", func(t *testing.T) {
		running := make(chan struct{})
		b := &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
			close(running)
			<-ctx.Done()
			return ctx.Err()
		}}
		s := wiretest.New(t, wiretest.Hooks{})
		stop := start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		<-running
		stop()
		check(t, b, s, "")
	})
}

func TestPauseTimeout(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const limit = 10 * time.Second
		b := &box{pause: func(ctx context.Context) (map[string]string, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves})
		stop := start(t, s, b, warm, func(c *runtime.Config) { c.PauseTimeout = limit })
		for _, th := range []core.ThreadID{"a", "b"} {
			s.Assign(on(th, 1, core.TurnID(th), longTTL))
		}
		wiretest.Wait(t, "both to be idle", func() bool { return len(s.Ends()) == 2 })
		begun := time.Now()
		stop()
		if d := time.Since(begun); d > limit {
			t.Errorf("took %v, longer than one PauseTimeout for both", d)
		}
		// There is time left to give the threads up.
		equal(t, "saves", s.Saves(), []wire.Save{{Release: true}, {Release: true}})
	})
}

// A person at a terminal sees that the runner has found botcore, and why it doesn't stop at
// once if botcore is gone.
func TestWhatIsSaidAtTheStartAndTheEnd(t *testing.T) {
	bubble(t, func(t *testing.T) {
		var down atomic.Bool
		b := &box{}
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: func(wire.Lease, wire.Save) error {
			if down.Load() {
				return core.ErrUnavailable
			}
			return nil
		}})
		var connected, waiting atomic.Bool
		stop := start(t, s, b, warm, func(c *runtime.Config) {
			c.Logger = slog.New(slog.NewMultiHandler(
				tell{"connected to botcore", func() { connected.Store(true) }},
				tell{"still stopping: waiting until the turns have stopped and botcore has the threads back", func() { waiting.Store(true) }}))
		})
		wiretest.Wait(t, "the runner to say that it is connected", connected.Load)
		s.Assign(on("th", 1, "t1", longTTL))
		wiretest.Wait(t, "the thread to be idle", func() bool { return len(s.Ends()) == 1 })
		down.Store(true)
		begun := time.Now()
		stopped := make(chan struct{})
		go func() { stop(); close(stopped) }()
		wiretest.Wait(t, "the runner to say what it waits for", waiting.Load)
		if d := time.Since(begun); d > 5*time.Second {
			t.Errorf("it said so after %v", d)
		}
		<-stopped
	})
}

// A Pause that ignores its context can't hold the thread forever.
func TestPauseThatHangs(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const ttl, limit = 30 * time.Second, 5 * time.Second
		hang := make(chan struct{})
		b := &box{pause: func(context.Context) (map[string]string, error) { <-hang; return nil, nil }}
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves})
		start(t, s, b, func(c *runtime.Config) { c.PauseTimeout = limit })
		s.Assign(on("th", 1, "t1", ttl))
		b.await(t, "open th", "run t1", "pause th")
		time.Sleep(limit + ttl)
		n := s.Calls("Heartbeat")
		time.Sleep(10 * ttl)
		if more := s.Calls("Heartbeat") - n; more > 0 {
			t.Errorf("%d heartbeats for a thread whose Pause had to end long ago", more)
		}
		close(hang)
		b.await(t, "open th", "run t1", "pause th", "the context from Open ended early", "close th")
	})
}

func TestNoPauseWithoutTheLease(t *testing.T) {
	t.Run("lost", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			b := &box{}
			s := wiretest.InMemory(wiretest.Hooks{Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
				return []wire.LeaseState{{Thread: l[0].Thread, Lost: true}}, nil
			}})
			start(t, s, b, warm)
			s.Assign(on("th", 1, "t1", longTTL))
			b.await(t, "open th", "run t1")
			begun := time.Now()
			b.await(t, "open th", "run t1", "close th")
			beforeSelfStop(t, begun)
			equal(t, "saves", len(s.Saves()), 0)
		})
	})
	t.Run("lost, says NextTurn", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{Next: func() (*wire.Assignment, error) { return nil, core.ErrLeaseLost }})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		s.Send(wiretest.Notice{Wake: "th"})
		b.await(t, "open th", "run t1", "close th")
		equal(t, "saves", len(s.Saves()), 0)
	})
	t.Run("parked", func(t *testing.T) {
		b := &box{run: func(ctx context.Context, _ core.ThreadID, tn runtime.Turn) error {
			_, err := tn.Ask(ctx, "k", runtime.Question{})
			return err
		}}
		s := wiretest.New(t, wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) {
			return wire.Outcome{Decision: wire.Parked}, nil
		}})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "close th")
		equal(t, "saves", len(s.Saves()), 0)
	})
}

func TestOpenFailureGivesTheThreadUp(t *testing.T) {
	b := &box{open: func(context.Context, runtime.Thread) error { return errors.New("no box") }}
	s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves})
	start(t, s, b, warm)
	s.Assign(on("th", 1, "t1", longTTL))
	b.await(t, "open th", "save th map[] release=true")
	equal(t, "ends", s.Ends(), []wire.End{{Turn: "t1", Status: wire.TurnFailed, Error: "opening the instance: no box"}})
}

func TestCancelWhileOpening(t *testing.T) {
	for name, result := range map[string]func(context.Context) error{
		"Open fails":    func(ctx context.Context) error { return ctx.Err() },
		"Open succeeds": func(context.Context) error { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			opening := make(chan struct{})
			b := &box{open: func(ctx context.Context, _ runtime.Thread) error {
				close(opening)
				<-ctx.Done()
				return result(ctx)
			}}
			s := wiretest.New(t, wiretest.Hooks{})
			start(t, s, b, warm)
			s.Assign(on("th", 1, "t1", longTTL))
			<-opening
			s.Cancel("th", "t1")
			wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == 1 })
			equal(t, "ends", s.Ends(), []wire.End{{Turn: "t1", Status: wire.TurnCancelled}})
			want := []string{"open th"}
			if name == "Open succeeds" {
				want = append(want, "close th")
			}
			b.await(t, want...)
		})
	}
}

func TestPauseFailureStillGivesTheThreadUp(t *testing.T) {
	for name, pause := range map[string]func(context.Context) (map[string]string, error){
		"error": func(context.Context) (map[string]string, error) {
			return map[string]string{"a": "1"}, errors.New("disk full")
		},
		"panic": func(context.Context) (map[string]string, error) { panic("oops") },
	} {
		t.Run(name, func(t *testing.T) {
			b := &box{pause: pause}
			s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves})
			start(t, s, b)
			s.Assign(on("th", 1, "t1", longTTL))
			b.await(t, "open th", "run t1", "pause th", "save th map[] release=true", "close th")
		})
	}
}

func TestSaveRefsRefused(t *testing.T) {
	t.Run("stale lease", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{SaveRefs: func(wire.Lease, wire.Save) error { return core.ErrLeaseLost }})
		start(t, s, b)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "pause th", "close th")
		equal(t, "calls of SaveRefs", s.Calls("SaveRefs"), 1)
	})
	t.Run("bad refs", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{SaveRefs: func(_ wire.Lease, s wire.Save) error {
			if len(s.Refs) > 0 {
				return core.ErrInvalid
			}
			return nil
		}})
		start(t, s, b)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "pause th", "close th")
		equal(t, "saves", s.Saves(), []wire.Save{{Refs: map[string]string{"snap": "th"}, Release: true}, {Release: true}})
	})
}

// The end of a turn is stored however long botcore was away, and the thread is not
// given up before. After the end, the instance is as warm as ever.
func TestEndTurnOutlastsTheLease(t *testing.T) {
	bubble(t, func(t *testing.T) {
		const ttl = 15 * time.Second
		b := &box{run: func(_ context.Context, _ core.ThreadID, tn runtime.Turn) error {
			tn.SetResult(string(tn.ID()))
			return nil
		}}
		var away atomic.Bool
		next := on("th", 1, "t2", ttl)
		s := wiretest.InMemory(wiretest.Hooks{
			SaveRefs: b.saves,
			End: func(e wire.End) (*wire.Assignment, error) {
				switch {
				case e.Turn == "t2":
					return nil, nil
				case away.Load():
					return nil, wiretest.ErrUnreachable
				}
				b.note("stored " + string(e.Result))
				return nil, nil
			},
			Next: func() (*wire.Assignment, error) { return &next, nil },
			Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
				if away.Load() {
					return nil, wiretest.ErrUnreachable
				}
				return []wire.LeaseState{{Thread: l[0].Thread}}, nil
			},
		})
		away.Store(true)
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", ttl))
		b.await(t, "open th", "run t1")
		began := time.Now()
		wiretest.Wait(t, "three leases and three refused ends", func() bool {
			return time.Since(began) > 3*ttl && len(s.Ends()) >= 3
		})
		b.await(t, "open th", "run t1")
		away.Store(false)
		b.await(t, "open th", "run t1", `stored "t1"`)
		s.Send(wiretest.Notice{Wake: "th"})
		b.await(t, "open th", "run t1", `stored "t1"`, "run t2")
	})
}

// Without heartbeats after a turn, its instance is neither kept nor paused: another
// runner may have the thread by then, and botcore can't refuse what a Pause does to
// a box.
func TestSelfStopAfterATurn(t *testing.T) {
	for name, idle := range map[string]time.Duration{"idle": time.Hour, "pausing": -1} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				b := &box{pause: func(ctx context.Context) (map[string]string, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}}
				s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves, Heartbeat: func([]wire.Lease) ([]wire.LeaseState, error) {
					return nil, wiretest.ErrUnreachable
				}})
				start(t, s, b, func(c *runtime.Config) { c.IdleTimeout, c.PauseTimeout = idle, time.Hour })
				begun := time.Now()
				s.Assign(on("th", 1, "t1", longTTL))
				want := []string{"open th", "run t1", "close th"}
				if idle < 0 {
					want = []string{"open th", "run t1", "pause th", "the context from Open ended early", "close th"}
				}
				b.await(t, want...)
				if d := time.Since(begun); d < longTTL/2 || d >= longTTL {
					t.Errorf("the instance was closed after %v of a lease of %v", d, longTTL)
				}
				equal(t, "ends", len(s.Ends()), 1)
			})
		})
	}
}

// Every botcore says how long the lease of a turn lasts. If one doesn't, the length
// of the offer has to do.
func TestAssignmentWithoutALeaseLength(t *testing.T) {
	bubble(t, func(t *testing.T) {
		b := &box{run: func(ctx context.Context, _ core.ThreadID, _ runtime.Turn) error {
			return wire.Sleep(ctx, longTTL*3/4) // for a self-stop
		}}
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves, Accept: func(a wiretest.Accept) (*wire.Assignment, *wire.Offer, error) {
			as := on("th", 1, a.Turn, 0)
			return &as, nil, nil
		}})
		start(t, s, b)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "pause th", "save th map[snap:th] release=true", "close th")
	})
}

// What ends the tries to store the end of a turn, and what the runner does then.
func TestEndTurnThatCannotBeStored(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, End: func(wire.End) (*wire.Assignment, error) { return nil, core.ErrDenied }})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "pause th", "save th map[snap:th] release=true", "close th")
		equal(t, "calls of EndTurn", len(s.Ends()), 1)
	})
	t.Run("lost", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{SaveRefs: b.saves, End: func(wire.End) (*wire.Assignment, error) { return nil, core.ErrLeaseLost }})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		b.await(t, "open th", "run t1", "close th")
	})
	t.Run("lost, says a heartbeat", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			b := &box{}
			s := wiretest.InMemory(wiretest.Hooks{
				SaveRefs: b.saves,
				End:      func(wire.End) (*wire.Assignment, error) { return nil, wiretest.ErrUnreachable },
				Heartbeat: func(l []wire.Lease) ([]wire.LeaseState, error) {
					return []wire.LeaseState{{Thread: l[0].Thread, Lost: true}}, nil
				},
			})
			start(t, s, b, warm)
			s.Assign(on("th", 1, "t1", longTTL))
			b.await(t, "open th", "run t1")
			begun := time.Now()
			b.await(t, "open th", "run t1", "close th")
			beforeSelfStop(t, begun)
		})
	})
	// An answer may still come through, so the thread is not given up.
	t.Run("the runner runs out of time", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			b := &box{}
			s := wiretest.InMemory(wiretest.Hooks{SaveRefs: b.saves, End: func(wire.End) (*wire.Assignment, error) { return nil, wiretest.ErrUnreachable }})
			stop := start(t, s, b, warm, func(c *runtime.Config) { c.PauseTimeout = 5 * time.Second })
			s.Assign(on("th", 1, "t1", longTTL))
			wiretest.Wait(t, "the first try", func() bool { return len(s.Ends()) > 0 })
			stop()
			equal(t, "calls", b.noted(), []string{"open th", "run t1", "close th"})
		})
	})
}

func TestSteer(t *testing.T) {
	results := map[string]string{"s1": `[{"role":"user","text":"left"},{"role":"user","text":"right"}]`, "s2": `[]`}
	b := &box{run: func(ctx context.Context, _ core.ThreadID, tn runtime.Turn) error {
		got, err := tn.Steer(ctx, "s1")
		if err != nil {
			return err
		}
		equal(t, "steer", got, []core.Message{{Role: "user", Text: "left"}, {Role: "user", Text: "right"}})
		if got, err = tn.Steer(ctx, "s2"); err != nil || len(got) != 0 {
			t.Errorf("got %v, %v", got, err)
		}
		return nil
	}}
	s := wiretest.New(t, wiretest.Hooks{Begin: func(b wire.Begin) (wire.Outcome, error) {
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(results[b.Key])}}, nil
	}})
	start(t, s, b)
	s.Assign(on("th", 1, "turn", longTTL))
	wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
	wantDone(t, s)
	equal(t, "begins", s.Begins(), []wire.Begin{{Turn: "turn", Key: "s1", Steer: true}, {Turn: "turn", Key: "s2", Steer: true}})
}

func TestSpawnABot(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{Begin: func(wire.Begin) (wire.Outcome, error) {
		return wire.Outcome{Decision: wire.Done, Result: wire.Result{Value: json.RawMessage(`{"thread_id":"c1"}`)}}, nil
	}}, func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Spawn(ctx, "child", runtime.Child{Bot: "helper", Input: "go"})
		return err
	})
	equal(t, "spawn", s.Begins()[0].Spawn, &wire.Spawn{Bot: "helper", Input: []core.Message{{Role: "user", Text: "go"}}})
	wantDone(t, s)
}

func TestDeleter(t *testing.T) {
	take := func(id int64, take string, th core.ThreadID, rt string) wiretest.Notice {
		return wiretest.Notice{Deleted: &wire.Deletion{
			ID: id, Take: take, Thread: th, Runtime: rt, Scope: core.Scope{"acme"}, Refs: map[string]wire.Ref{"box": {Value: "b1", Seq: 5}},
		}}
	}
	notice := func(id int64, th core.ThreadID, rt string) wiretest.Notice { return take(id, "a", th, rt) }
	t.Run("confirmed", func(t *testing.T) {
		var got runtime.Thread
		b := &box{deleted: func(_ context.Context, th runtime.Thread) error { got = th; return nil }}
		s := wiretest.New(t, wiretest.Hooks{})
		start(t, s, b)
		s.Send(notice(7, "th", "agent"))
		wiretest.Wait(t, "the confirmation", func() bool { return len(s.Confirmed()) == 1 })
		equal(t, "id", s.Confirmed(), []string{"7/a"})
		equal(t, "thread", got, runtime.Thread{ID: "th", Scope: core.Scope{"acme"}, Refs: map[string]runtime.Ref{"box": {Value: "b1", Seq: 5}}})
	})
	t.Run("held", func(t *testing.T) {
		b := &box{}
		s := wiretest.New(t, wiretest.Hooks{})
		start(t, s, b, warm)
		s.Assign(on("th", 1, "t1", longTTL))
		wiretest.Wait(t, "the thread to be idle", func() bool { return len(s.Ends()) == 1 })
		s.Send(notice(7, "th", "agent"))
		b.await(t, "open th", "run t1", "close th", "deleted th")
		equal(t, "saves", len(s.Saves()), 0)
	})
	t.Run("failed", func(t *testing.T) {
		calls := 0
		b := &box{deleted: func(context.Context, runtime.Thread) error {
			if calls++; calls == 1 {
				return errors.New("no network")
			}
			panic("oops")
		}}
		s := wiretest.New(t, wiretest.Hooks{})
		stop := start(t, s, b)
		s.Send(notice(7, "th", "agent"))
		b.await(t, "deleted th")
		// The runner may still be busy with the first notice, and ignore some.
		wiretest.Wait(t, "the second try", func() bool {
			s.Send(notice(7, "th", "agent"))
			return len(b.noted()) >= 2
		})
		stop()
		equal(t, "confirmed", len(s.Confirmed()), 0)
	})
	t.Run("in progress", func(t *testing.T) {
		finish := make(chan struct{})
		b := &box{deleted: func(context.Context, runtime.Thread) error { <-finish; return nil }}
		s := wiretest.New(t, wiretest.Hooks{})
		start(t, s, b)
		s.Send(notice(7, "th", "agent"))
		s.Send(take(7, "b", "th", "agent"))
		s.Send(notice(8, "other", "agent")) // so the repeat has been read by now
		wiretest.Wait(t, "both notices", func() bool { return slices.Contains(b.noted(), "deleted other") })
		close(finish)
		wiretest.Wait(t, "both confirmations", func() bool { return len(s.Confirmed()) == 2 })
		equal(t, "calls", len(b.noted()), 2)
		got := s.Confirmed()
		slices.Sort(got)
		equal(t, "confirmed", got, []string{"7/b", "8/a"}) // the last notice of each
	})
	t.Run("no Deleter, and no such runtime", func(t *testing.T) {
		s := wiretest.New(t, wiretest.Hooks{})
		stop := start(t, s, &agent{})
		s.Send(notice(6, "th", "else"))
		s.Send(notice(7, "th", "agent"))
		wiretest.Wait(t, "the confirmation", func() bool { return len(s.Confirmed()) > 0 })
		stop()
		equal(t, "confirmed", s.Confirmed(), []string{"7/a"})
	})
}

// tell is a log that calls fn at a line with this message.
type tell struct {
	msg string
	fn  func()
}

func (tell) Enabled(context.Context, slog.Level) bool { return true }
func (l tell) Handle(_ context.Context, r slog.Record) error {
	if r.Message == l.msg {
		l.fn()
	}
	return nil
}
func (l tell) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l tell) WithGroup(string) slog.Handler      { return l }
