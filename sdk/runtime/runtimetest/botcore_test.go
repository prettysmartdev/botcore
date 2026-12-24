package runtimetest

import (
	"log/slog"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// A NextTurn that names an earlier turn than the newest starts nothing, and one
// whose answer was lost gets the same turn again.
func TestNextTurnHonoursTheLastTurn(t *testing.T) {
	b := newBotcore("agent", Config{AskLimit: time.Hour, Logger: slog.New(slog.DiscardHandler)})
	t.Cleanup(b.close)
	b.addRunner("r")
	rt := wire.RuntimeInfo{Name: "agent"}
	b.update(func() { b.runners["r"].rt = &rt })
	l := wire.Lease{Thread: threadID, Epoch: 1, RunnerID: "r"}

	ask := func(last, want core.TurnID) {
		t.Helper()
		a, err := b.NextTurn(l, wiretest.Next{Last: last, Runtime: rt})
		if err != nil {
			t.Fatal(err)
		}
		var got core.TurnID
		if a != nil {
			got = a.Turn.ID
		}
		if got != want {
			t.Errorf("after %q: got %q, want %q", last, got, want)
		}
	}
	end := func(turn core.TurnID) {
		t.Helper()
		if next, err := b.EndTurn(l, wire.End{Turn: turn, Status: wire.TurnDone}); err != nil || next != nil {
			t.Fatalf("ending %s: %v, %v", turn, next, err)
		}
	}
	first := b.submit([]core.Message{{Text: "one"}})
	end(first)
	ask(first, "") // nothing waits
	second := b.submit([]core.Message{{Text: "two"}})
	ask("", "")
	ask(first, second)
	ask(first, second) // the answer was lost
	ask(second, "")    // it is running already
	end(second)
	third := b.submit([]core.Message{{Text: "three"}})
	ask(first, "") // late
	ask(second, third)
}
