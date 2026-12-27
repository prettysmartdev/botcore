package runner

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

// A step's function that has returned takes nothing more. A call whose output was
// on its way then can still be given up.
func TestACallIsGivenUpAfterItsStep(t *testing.T) {
	for name, turnIsOver := range map[string]bool{"the turn is over": true, "the step is done": false} {
		t.Run(name, func(t *testing.T) {
			turn, stop := context.WithCancel(t.Context())
			defer stop()
			r := newRecord(Attempt{turn: turn, session: &session{rt: &Runtime{}}}, "", nil)
			c := &openCall{r: r, key: "a", step: &heldStep{done: make(chan struct{}), outcome: make(chan outcome, 1)}}
			c.step.outcome <- outcome{} // that nobody has taken
			if turnIsOver {
				stop()
			} else {
				close(c.step.done)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				c.Abandon(journal.ErrEnded)
				if err := c.store(outcome{}); (err != nil) != turnIsOver {
					t.Errorf("storing after that gives %v", err)
				}
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the call is never given up")
			}
		})
	}
}

// The turn must not go on because its agent ended before the turn was failed.
func TestTheAttemptEndsWithItsFailure(t *testing.T) {
	why := errors.New("why")
	var failed error
	r := newRecord(Attempt{turn: t.Context(), session: &session{}, Fail: func(err error) { failed = err }}, "", slog.Default())
	attempt, err := journal.NewServer(slog.Default()).Register(strings.Repeat("t", 43), r)
	if err != nil {
		t.Fatal(err)
	}
	r.attempt = attempt
	r.why = why // and nobody has come to say so
	r.end()
	if failed != why {
		t.Errorf("the turn has failed with %v", failed)
	}
}

// Once the journal has failed, the step of a call stays open: what the turn is
// told is that nobody knows its end.
func TestNothingIsStoredAfterAFailure(t *testing.T) {
	r := newRecord(Attempt{turn: t.Context(), session: &session{rt: &Runtime{}}}, "", slog.Default())
	r.broken = errors.New("why")
	c := &openCall{r: r, key: "a", step: &heldStep{done: make(chan struct{}), outcome: make(chan outcome, 1)}}
	close(c.step.done)
	if err := c.store(outcome{}); err != errOver {
		t.Errorf("storing gives %v", err)
	}
	c.Abandon(journal.ErrUnknown)
	c.Abandon(journal.ErrEnded)
	if len(c.step.outcome) > 0 {
		t.Error("the step got an outcome")
	}
}
