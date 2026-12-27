// Package report is what the load generator tells the suite about the turns that it
// submitted and the streams that it read.
package report

import "time"

// Port is where the load generator listens, for the suite and for the runners, which
// tell it about each piece of work that they do.
const Port = 9000

// The runtimes of the test runners.
const (
	// Steady can replay. A turn does a step that may be repeated, and one that must not.
	Steady = "steady"
	// Fragile can't replay, so a turn of it that loses its runner fails.
	Fragile = "fragile"
	// Long can replay, and its turns take longer than a runner has to finish. So a runner
	// that is told to stop has to hand them back.
	Long = "long"
	// Typed is Steady again, on the SDK for TypeScript: runner.mjs.
	Typed = "typed"
)

// Work is the input of a turn.
type Work struct {
	// Ms is how long the turn takes, in milliseconds.
	Ms int `json:"ms"`
}

// Ran is what a runner tells about a step that it is about to do. Run is new each time
// that the step's function is called, so two of them for a step are a repeat.
type Ran struct {
	Turn string `json:"turn"`
	Step string `json:"step"`
	Once bool   `json:"once"`
	Run  string `json:"run"`
}

// Failure is an error that a call of the SDK returned, after everything that the SDK
// tried by itself.
type Failure struct {
	At   time.Time `json:"at"`
	Call string    `json:"call"`
	Text string    `json:"text"`
	// Took is how long the call took until then, in milliseconds.
	Took int64 `json:"took"`
}

// Report is the state of the load, and at its end the verdict.
type Report struct {
	// Threads that were made, and turns whose submit was accepted.
	Threads   int `json:"threads"`
	Submitted int `json:"submitted"`
	// How the turns ended that have, by status.
	Ended map[string]int `json:"ended"`
	// Which turns failed, with the runtime and the error. All of them, because
	// the suite judges each.
	Failed []string `json:"failed,omitempty"`
	// Errors that an app would see. Each submit was repeated until it was accepted.
	Errors   int       `json:"errors"`
	Failures []Failure `json:"failures,omitempty"`
	// How long turns took from the submit to the event that they ended, and how long
	// submits took, in milliseconds.
	TurnP50, TurnP99, TurnMax       int64
	SubmitP50, SubmitP99, SubmitMax int64
	// Seconds since the load began.
	Seconds float64 `json:"seconds"`
	// Events that each reader got, how often one was told to read again because the
	// store's history changed, and the longest time that one of them had no event while turns were submitted.
	Events     []int `json:"events"`
	Reloads    int   `json:"reloads"`
	MaxSilence int64 `json:"maxSilence"`
	// Steps that were done more than once although they could, which is allowed.
	Repeated int `json:"repeated"`
	// Turns that a runner began more than once.
	Restarted int `json:"restarted"`
	// Everything that must not be, 50 at most. Only complete at the end.
	Wrong []string `json:"wrong,omitempty"`
}
