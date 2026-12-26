package model

import (
	"encoding/json"
	"time"
)

// What runners and the engine give each other. The engine works with these values,
// and a frontend passes them on.

// RuntimeInfo is what a runner declared about the runtime that will run a
// thread.
type RuntimeInfo struct {
	Version string
	Caps    Capabilities
}

// Offer gives a runner a thread, and names the turn that waits. The turn has not
// started until the runner accepts it.
type Offer struct {
	Lease   Lease
	Turn    string
	Runtime string
	// TTL is how long the lease lasts if it is not extended.
	TTL time.Duration
	// Trace is the turn's.
	Trace string
}

// Assignment gives a runner a thread and the turn to run.
type Assignment struct {
	Lease   Lease
	Thread  Thread
	Refs    map[string]Ref
	Turn    Turn
	Attempt int
	TTL     time.Duration
	// TenantID and RuntimeID stand for the names of the thread's. Who hands the
	// assignment out sets them.
	TenantID, RuntimeID string
}

// Outcome is the answer to BeginStep. Exactly one field is set.
type Outcome struct {
	Run     int   // do the work; the attempt number
	Done    *Step // the stored outcome: done or failed
	Unknown bool
	Parked  bool
	Wait    time.Duration
}

// StepSpec says what kind of step begins. Exactly one of the pointers is set,
// or none for a step whose work the runner does.
type StepSpec struct {
	Effect Effect
	Ask    *Ask
	Spawn  *Spawn
	Join   *Join
	Steer  *Steer
	// Rerun says that the runner ran this step before under the same lease,
	// and that it failed.
	Rerun bool
}

// Kind is the kind of step that begins.
func (s StepSpec) Kind() StepKind {
	switch {
	case s.Ask != nil:
		return KindAsk
	case s.Spawn != nil:
		return KindSpawn
	case s.Join != nil:
		return KindJoin
	case s.Steer != nil:
		return KindSteer
	}
	return KindStep
}

// Ask is a question to store.
type Ask struct{ Question json.RawMessage }

// Spawn is a child to create, for a runtime or a bot.
type Spawn struct {
	Runtime string
	Bot     string
	Input   []Message
	Refs    map[string]string
}

// Join is a wait for children.
type Join struct{ Threads []string }

// Steer takes the input that was sent to the running turn and that no
// earlier steer step took.
type Steer struct{}

// Work is something to send to a runner. Exactly one field is set.
type Work struct {
	Offer   *Offer
	Cancel  *WorkCancel
	Wake    *WorkWake
	Deleted *Deletion
}

// WorkCancel says a running turn was cancelled.
type WorkCancel struct {
	Thread string
	Turn   string
}

// WorkWake says a thread the runner holds between turns has a turn to run.
type WorkWake struct{ Thread string }

// CancelTarget names what to cancel. Exactly one field is set.
type CancelTarget struct {
	Turn   string
	Thread string // every turn of the thread that has not ended
	Tree   string // the same, for the thread and every thread below it
}

// LeaseState is the answer to one renewal.
type LeaseState struct {
	Thread string
	Lost   bool
	// The lease still stands and was not extended: the thread was locked, or
	// a turn waits for the owner to accept it.
	NotRenewed bool
	// The running turn, if it is cancel-requested.
	CancelledTurn string
	// The thread is held idle and has work.
	Waiting bool
	// The turn that runs under this lease. Empty if none.
	RunningTurn string
}
