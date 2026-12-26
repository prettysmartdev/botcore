package client

import (
	"context"
	"iter"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// TurnStatus is what a turn is doing, or how it ended.
type TurnStatus string

const (
	// TurnQueued means that it waits for a runner, or for the turns before it.
	TurnQueued TurnStatus = "queued"
	// TurnRunning means that a runner has accepted it.
	TurnRunning TurnStatus = "running"
	// TurnParked means that it waits for an answer or for children, and holds no
	// runner.
	TurnParked    TurnStatus = "parked"
	TurnDone      TurnStatus = "done"
	TurnFailed    TurnStatus = "failed"
	TurnCancelled TurnStatus = "cancelled"
)

// Effect is what botcore does with a step when its turn runs again.
type Effect string

const (
	// Pure steps are repeated.
	Pure Effect = "pure"
	// Idempotent steps are repeated with the same key.
	Idempotent Effect = "idempotent"
	// Once steps are never repeated.
	Once Effect = "once"
)

// StepStatus is what became of a step.
type StepStatus string

const (
	// StepRunning means that it has begun, no outcome is stored, and its turn has not
	// ended. A question that waits for an answer is one, and so is a step whose
	// runner was lost, until the turn comes to it again.
	StepRunning StepStatus = "running"
	// StepDone means that its result is stored.
	StepDone StepStatus = "done"
	// StepFailed means that its error is stored: that of a Once step, or of a
	// question that nobody answered in time. Any other step that fails can be run
	// again, so it stays without an outcome.
	StepFailed StepStatus = "failed"
	// StepUnknown means that nobody knows whether its work was done: a Once step
	// that was lost with its runner, or had no stored outcome when its turn ended.
	StepUnknown StepStatus = "unknown"
	// StepUnfinished means that its turn ended before it had a stored outcome, for
	// any other step.
	StepUnfinished StepStatus = "unfinished"
)

// TurnSummary is a turn as a list shows it. It has no input, result or error: these
// are in the events.
type TurnSummary struct {
	ID core.TurnID
	// Status is empty if botcore has one that this version doesn't know.
	Status TurnStatus
	// Attempts is how often a runner started it since it last parked.
	Attempts int
	// RuntimeVersion is the version of the runtime that started it. Empty if none
	// has.
	RuntimeVersion string
	// QuestionOpen says that an answer to a question of the turn would be accepted.
	QuestionOpen bool
	Created      time.Time
	// Started is when it first started, and Ended when it ended. Zero if it hasn't.
	Started, Ended time.Time
	// Steps are in the order in which botcore's database sorts their keys, and not in
	// that in which they began. It is the same for every page, but Postgres and SQLite
	// can sort the same keys differently.
	Steps []StepSummary
	// MoreSteps is empty if Steps has all. Otherwise it is the PageOptions.Page with
	// which ListTurns gives this turn alone, with the steps after these.
	MoreSteps string
}

// StepSummary is a step as a list shows it, without its result or error.
type StepSummary struct {
	Key string
	// Effect is empty for a step whose work botcore does, such as a question, the
	// start of a child or a wait for children.
	Effect Effect
	// Status is empty if botcore has one that this version doesn't know.
	Status StepStatus
	// Attempts is how often it began.
	Attempts int
	Began    time.Time // the first time
}

// TurnPage is a part of the list of a thread's turns.
type TurnPage struct {
	Turns []TurnSummary
	// Next is what to read the next page with. Empty on the last page.
	Next string
}

// ListTurns reads a page of a thread's turns, the newest first, with their steps. It
// needs the verb read. Botcore gives 20 turns for a limit of 0, and 100 at most,
// each with up to 100 steps. AllTurns goes through all of both.
func (c *Client) ListTurns(ctx context.Context, th core.ThreadID, o PageOptions) (_ TurnPage, err error) {
	ctx, span := c.call(ctx, wire.SpanListTurns, wire.Attrs{Thread: th})
	defer span.EndCall(ctx, &err)
	turns, next, err := c.conn.ListTurns(ctx, th, o.Limit, o.Page)
	page := TurnPage{Next: next}
	for _, t := range turns {
		out := TurnSummary{ID: t.ID, Status: TurnStatus(t.Status), Attempts: t.Attempts, RuntimeVersion: t.RuntimeVersion, QuestionOpen: t.QuestionOpen,
			Created: t.Created, Started: t.Started, Ended: t.Ended, MoreSteps: t.MoreSteps}
		for _, s := range t.Steps {
			out.Steps = append(out.Steps, StepSummary{Key: s.Key, Effect: Effect(s.Effect), Status: StepStatus(s.Status), Attempts: s.Attempts, Began: s.Began})
		}
		page.Turns = append(page.Turns, out)
	}
	return page, err
}

// AllTurns goes through all turns of a thread, the newest first, each with all of
// its steps, and reads a page whenever it needs one. It ends after the first error.
func (c *Client) AllTurns(ctx context.Context, th core.ThreadID) iter.Seq2[TurnSummary, error] {
	return func(yield func(TurnSummary, error) bool) {
		for t, err := range all(func(page string) ([]TurnSummary, string, error) {
			p, err := c.ListTurns(ctx, th, PageOptions{Page: page})
			return p.Turns, p.Next, err
		}) {
			seen := seenPages{}
			for err == nil && t.MoreSteps != "" {
				if err = seen.add(t.MoreSteps); err != nil {
					break
				}
				var rest TurnPage
				if rest, err = c.ListTurns(ctx, th, PageOptions{Page: t.MoreSteps}); err == nil {
					t.MoreSteps = ""
					for _, more := range rest.Turns { // the one
						t.Steps, t.MoreSteps = append(t.Steps, more.Steps...), more.MoreSteps
					}
				}
			}
			if err != nil {
				yield(TurnSummary{}, err)
				return
			}
			if !yield(t, nil) {
				return
			}
		}
	}
}
