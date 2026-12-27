package runtimetest

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// The stand-in hands turns over as botcore does.
func TestHandOver(t *testing.T) {
	b := newBotcore("agent", Config{AskLimit: time.Hour, Logger: slog.New(slog.DiscardHandler)})
	t.Cleanup(b.close)
	b.addRunner("r")
	rt := wire.RuntimeInfo{Name: "agent"}
	b.update(func() { b.runners["r"].rt = &rt })
	l := wire.Lease{Thread: threadID, Epoch: 1, RunnerID: "r"}

	offered := func(what string, o *wire.Offer, err error, want core.TurnID) {
		t.Helper()
		var got core.TurnID
		if o != nil {
			got = o.Turn
		}
		if err != nil || got != want {
			t.Errorf("%s offered %q, %v; want %q", what, got, err, want)
		}
	}
	next := func(want core.TurnID) {
		t.Helper()
		o, err := b.NextTurn(l, rt)
		offered("NextTurn", o, err, want)
	}
	end := func(turn, want core.TurnID) {
		t.Helper()
		o, err := b.EndTurn(l, wire.End{Turn: turn, Status: wire.TurnDone})
		offered("EndTurn", o, err, want)
	}
	accept := func(turn, starts, want core.TurnID) {
		t.Helper()
		a, o, err := b.AcceptTurn(l, turn, rt)
		offered("AcceptTurn", o, err, want)
		var got core.TurnID
		if a != nil {
			got = a.Turn.ID
		}
		if got != starts {
			t.Errorf("accepting %q started %q; want %q", turn, got, starts)
		}
	}
	beat := func(want wire.LeaseState) {
		t.Helper()
		want.Thread = threadID
		states, err := b.Heartbeat([]wire.Lease{l})
		if err != nil || len(states) != 1 || states[0] != want {
			t.Errorf("heartbeat: %+v, %v; want %+v", states, err, want)
		}
	}
	started := func(want int) {
		t.Helper()
		n := 0
		for _, e := range b.events {
			if e.Type == "turn.started" {
				n++
			}
		}
		if n != want {
			t.Errorf("%d turns were started; want %d", n, want)
		}
	}
	first := b.submit([]core.Message{{Text: "one"}})
	beat(wire.LeaseState{NotRenewed: true}) // nobody waits for ever for the runner
	started(0)
	refused := func(what string, err error, want *core.Error) {
		t.Helper()
		var got *core.Error
		if !errors.As(err, &got) || got.Code != want.Code || got.Message != want.Message {
			t.Errorf("%s: %v; want %v", what, err, want)
		}
	}
	begin := func(turn core.TurnID) error {
		_, err := b.BeginStep(l, wire.Begin{Turn: turn, Key: "k", Effect: wire.Pure})
		return err
	}
	refused("a step of a turn that was only offered", begin(first), &core.Error{Code: core.CodeInvalid, Message: "turn turn-1 is queued, not running"})
	refused("a step of no turn", begin("turn-9"), &core.Error{Code: core.CodeNotFound, Message: "there is no turn turn-9"})
	accept(first, first, "")
	accept(first, first, "") // the answer was lost
	started(1)
	next("") // it is running already
	beat(wire.LeaseState{})
	end(first, "")
	refused("a step of a turn that is over", begin(first), &core.Error{Code: core.CodeInvalid, Message: "turn turn-1 is done, not running"})
	next("")
	second := b.submit([]core.Message{{Text: "two"}})
	beat(wire.LeaseState{Waiting: true})
	next(second)
	end(first, second)
	accept(first, "", second)
	started(1)
	accept(second, second, "")
	accept(first, "", "") // late
	beat(wire.LeaseState{})
	third := b.submit([]core.Message{{Text: "three"}})
	b.cancel(third)
	end(second, "")
	accept(third, "", "")
	started(2)

	// What was only offered goes back as it was.
	fourth := b.submit([]core.Message{{Text: "four"}})
	next(fourth)
	if err := b.SaveRefs(l, wire.Save{Release: true}); err != nil {
		t.Fatal(err)
	}
	l.Epoch++ // offered again at once
	started(2)
	accept(fourth, fourth, "")
	if n := b.turn(fourth).attempts; n != 1 {
		t.Errorf("attempt %d; want 1", n)
	}
	if err := b.SaveRefs(l, wire.Save{Release: true, Unstarted: fourth}); err != nil {
		t.Fatal(err)
	}
	if n := b.turn(fourth).attempts; n != 0 {
		t.Errorf("%d attempts after it was handed back; want 0", n)
	}
	if _, _, err := b.AcceptTurn(l, fourth, rt); err == nil {
		t.Error("a turn was accepted after its release")
	}
}

// A turn whose runner stopped goes on under the next lease, as the same attempt. After
// 10 times, each further one is another attempt.
func TestStoppedTurnIsNoAttempt(t *testing.T) {
	b := newBotcore("agent", Config{})
	defer b.close()
	b.addRunner("r")
	rt := wire.RuntimeInfo{Name: "agent", Replay: true}
	b.update(func() { b.runners["r"].rt = &rt })
	turn := b.submit([]core.Message{{Text: "one"}})
	l := wire.Lease{Thread: threadID, Epoch: 1, RunnerID: "r"}
	for stopped := range 13 {
		if _, _, err := b.AcceptTurn(l, turn, rt); err != nil {
			t.Fatal(err)
		}
		if n, want := b.turn(turn).attempts, max(1, stopped-9); n != want {
			t.Fatalf("attempt %d after %d stops; want %d", n, stopped, want)
		}
		if err := b.SaveRefs(l, wire.Save{Release: true, Stopped: turn}); err != nil {
			t.Fatal(err)
		}
		l.Epoch++
	}
}

// The same if the runner stops before the turn begins there, with a step from an earlier
// run or without one.
func TestUnstartedTurnIsNoAttempt(t *testing.T) {
	for _, steps := range []int{0, 1} {
		b := newBotcore("agent", Config{})
		defer b.close()
		b.addRunner("r")
		rt := wire.RuntimeInfo{Name: "agent", Replay: true}
		b.update(func() { b.runners["r"].rt = &rt })
		turn := b.submit([]core.Message{{Text: "one"}})
		l := wire.Lease{Thread: threadID, Epoch: 1, RunnerID: "r"}
		for back := range 13 {
			if _, _, err := b.AcceptTurn(l, turn, rt); err != nil {
				t.Fatal(err)
			}
			if n, want := b.turn(turn).attempts, max(1, back-9); n != want {
				t.Fatalf("with %d steps: attempt %d after %d returns; want %d", steps, n, back, want)
			}
			save := wire.Save{Release: true, Unstarted: turn}
			if back < steps {
				if _, err := b.BeginStep(l, wire.Begin{Turn: turn, Key: "k", Effect: wire.Pure}); err != nil {
					t.Fatal(err)
				}
				save.Unstarted, save.Stopped = "", turn
			}
			if err := b.SaveRefs(l, save); err != nil {
				t.Fatal(err)
			}
			l.Epoch++
		}
	}
}

// A turn that has lost its runner is still the running one, so input goes to it,
// as with botcore.
func TestSteerALostTurn(t *testing.T) {
	b := newBotcore("agent", Config{})
	defer b.close()
	b.addRunner("r")
	rt := wire.RuntimeInfo{Name: "agent", Replay: true, Steer: true}
	b.update(func() { b.runners["r"].rt = &rt })
	turn := b.submit([]core.Message{{Text: "one"}})
	if _, _, err := b.AcceptTurn(wire.Lease{Thread: threadID, Epoch: 1, RunnerID: "r"}, turn, rt); err != nil {
		t.Fatal(err)
	}
	b.retire("r", true)
	if id, steered := b.steer([]core.Message{{Text: "two"}}); id != turn || !steered {
		t.Errorf("the input went to %s, steered: %v; want %s", id, steered, turn)
	}
}

func TestSpawnChecksRefs(t *testing.T) {
	b := newBotcore("agent", Config{})
	defer b.close()
	_, err := b.spawn(&turn{id: "turn-1"}, &step{}, &wire.Spawn{Runtime: "agent", Refs: map[string]string{"a": strings.Repeat("x", maxRefBytes+1)}})
	if !errors.Is(err, core.ErrInvalid) || len(b.children) != 0 {
		t.Errorf("got %v and %d children; want invalid and none", err, len(b.children))
	}
}
