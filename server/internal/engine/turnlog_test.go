package engine

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestTurnLog(t *testing.T) {
	out := &output{}
	l := newTurnLog(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	th := model.Thread{ID: "th", Runtime: "echo", Scope: model.Scope{"acme"}}
	l.add([]turnChange{{thread: th, turn: "a", attempt: 1, status: model.TurnRunning}, {thread: th, turn: "a", status: model.TurnParked}})
	l.add([]turnChange{{thread: th, turn: "a", attempt: 1, status: model.TurnRunning}})
	l.add([]turnChange{{thread: th, turn: "a", status: model.TurnFailed, err: "no model"}, {thread: th, turn: "b", status: model.TurnDone}})
	if n := len(out.lines(LogTurnStarted)); n != 2 {
		t.Errorf("%d lines about starts", n)
	}
	if n := len(out.lines(LogTurnParked)); n != 1 {
		t.Errorf("%d lines about a wait", n)
	}
	ends := out.lines(LogTurnEnded)
	if len(ends) != 2 {
		t.Fatalf("the ends are %q", ends)
	}
	for _, want := range []string{"thread=th", "turn=a", "tenant=acme", "runtime=echo", "status=failed", "duration=", `error="no model"`} {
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
	quiet.add([]turnChange{{thread: th, turn: "c", attempt: 1, status: model.TurnRunning}})
	if len(quiet.started) != 0 || len(out.lines("turn=c")) != 0 {
		t.Error("turns are logged at the info level")
	}
}
