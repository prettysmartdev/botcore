package engine

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func TestTurnLog(t *testing.T) {
	out := &output{}
	l := newTurnLog(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	th := model.Thread{ID: "th", Runtime: "echo", Scope: model.Scope{"acme"}}
	l.add([]store.TurnChange{{Thread: th, Turn: "a", Start: store.Start{Attempt: 1}, Status: model.TurnRunning}, {Thread: th, Turn: "a", Status: model.TurnParked}})
	l.add([]store.TurnChange{{Thread: th, Turn: "a", Start: store.Start{Attempt: 1}, Status: model.TurnRunning}})
	l.add([]store.TurnChange{{Thread: th, Turn: "a", Status: model.TurnFailed, ErrorBytes: len("no model")}, {Thread: th, Turn: "b", Status: model.TurnDone}})
	if n := len(out.lines(model.LogTurnStarted)); n != 2 {
		t.Errorf("%d lines about starts", n)
	}
	if n := len(out.lines(model.LogTurnParked)); n != 1 {
		t.Errorf("%d lines about a wait", n)
	}
	ends := out.lines(model.LogTurnEnded)
	if len(ends) != 2 {
		t.Fatalf("the ends are %q", ends)
	}
	for _, want := range []string{"thread=th", "turn=a", "tenant=acme", "runtime=echo", "status=failed", "duration=", "error_bytes=8"} {
		if !strings.Contains(ends[0], want) {
			t.Errorf("%q doesn't have %s", ends[0], want)
		}
	}
	// Its start was elsewhere.
	if strings.Contains(ends[1], "duration=") {
		t.Errorf("the line is %s", ends[1])
	}

	for i := range 3 * startedOf {
		l.start(fmt.Sprint(i))
	}
	if n := len(l.started); n > startedOf {
		t.Errorf("%d turns are remembered", n)
	}

	// Without the level it remembers nothing.
	quiet := newTurnLog(slog.New(slog.NewTextHandler(out, nil)))
	quiet.add([]store.TurnChange{{Thread: th, Turn: "c", Start: store.Start{Attempt: 1}, Status: model.TurnRunning}})
	if len(quiet.started) != 0 || len(out.lines("turn=c")) != 0 {
		t.Error("turns are logged at the info level")
	}
}
