package model

import "time"

// StepStatus is what became of a step, as a list shows it.
type StepStatus string

const (
	StepIsRunning    StepStatus = "running"    // begun, without an outcome, in a turn that has not ended
	StepIsDone       StepStatus = "done"       // its result is stored
	StepIsFailed     StepStatus = "failed"     // its error is stored
	StepIsUnknown    StepStatus = "unknown"    // nobody knows whether its work was done, and it isn't repeated
	StepIsUnfinished StepStatus = "unfinished" // its turn ended before it did
)

// StatusOfStep is what became of a step, from its row in the journal and the
// status of its turn. A step that has only begun can have an outcome for as long as
// its turn goes on. After that nobody stores one, and of a step that is never
// repeated somebody has to know that its work may have been done.
func StatusOfStep(state StepState, effect Effect, turn TurnStatus) StepStatus {
	switch {
	case state != StepBegun:
		return StepStatus(state)
	case !turn.Ended():
		return StepIsRunning
	case effect == EffectOnce:
		return StepIsUnknown
	}
	return StepIsUnfinished
}

// TurnSummary is a turn as a list shows it.
type TurnSummary struct {
	ID     string
	N      int64 // orders the turns of a thread
	Status TurnStatus
	// Attempts is how often it started since it last parked.
	Attempts       int
	RuntimeVersion string // empty if it never started
	// QuestionOpen: an answer to a question of the turn would be accepted.
	QuestionOpen bool
	CreatedAt    time.Time
	StartedAt    time.Time // the first time, or zero
	EndedAt      time.Time // zero while it has not ended
	Steps        []StepSummary
}

// StepSummary is a step as a list shows it.
type StepSummary struct {
	Key      string
	Effect   Effect
	Status   StepStatus
	Attempts int
	BeganAt  time.Time // the first time
}
