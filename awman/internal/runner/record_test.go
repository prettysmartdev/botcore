package runner

import (
	"context"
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
