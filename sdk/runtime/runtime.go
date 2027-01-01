// Package runtime connects agent code to botcore. Wrap an agent loop with
// Custom, or implement Runtime where instances need opening and closing, and
// hand it to Run. botcore then sends turns, and keeps what they do so that
// another runner can carry on if this one is lost.
package runtime

import (
	"context"
	"encoding/json"
	"iter"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Capabilities are what a runtime declares it can do. botcore falls back where
// one is false.
type Capabilities struct {
	// Replay: a turn that lost its runner can run again from the top, because
	// a rerun asks for the same steps. Without it, such a turn fails.
	Replay bool
	// Steer: input can reach a running turn. Without it, input that arrives
	// during a turn waits for the next one.
	Steer bool
	// Park: a turn can stop at a question or a join and resume later,
	// anywhere. Without it, the turn holds its runner while it waits.
	Park bool
}

// Runtime knows how to run one kind of agent.
//
// A Runtime may also have a method Version() string. A crashed or parked turn
// resumes only on the version that started it.
type Runtime interface {
	// Name is what threads refer to the runtime by.
	Name() string
	Capabilities() Capabilities
	// Open creates the instance for a thread, or restores it from th.Refs. If
	// it returns an error, the turn fails with it.
	//
	// ctx lasts until Close has returned, so processes and connections of the
	// instance can depend on it. It ends earlier if the lease is lost, or if the
	// turn has to stop before Open has returned.
	Open(ctx context.Context, th Thread) (Session, error)
}

// Session is the live instance for one thread. botcore runs one turn at a time
// on it.
//
// It stays open between turns for as long as the runner holds the thread, also
// after a turn that failed or panicked. A Session that can be left broken by a
// turn, for example because its process died, has to notice and repair that at
// the start of the next RunTurn. A runner closes one instance of a thread before
// it opens another, unless Close takes longer than Config.PauseTimeout.
type Session interface {
	// RunTurn runs one turn. Returning nil means that the turn is done, and
	// any other error than those below that it failed. If the runner stood still
	// for too long to keep the thread, or a call on t gave up because botcore
	// couldn't be reached, no failure is stored: the turn runs again, whatever the
	// error. A time limit of the runtime's own that ends such a call counts too: a
	// deadline, or a cancel whose cause is a context.DeadlineExceeded. If the limit
	// is over before the call, or the cancel has another cause, that is the turn's
	// own failure. A turn of a runtime that can't replay fails all the same.
	//
	// It is better to wait for the turn's steps before returning. If the turn runs
	// again, it does so at once, and the function of a Pure or Idempotent step that
	// goes on after its ctx has ended can overlap with the next run of it.
	//
	// ctx ends when the turn has to stop, and context.Cause says why:
	// core.ErrCancelled, core.ErrLeaseLost, or that the runner is stopping.
	// Return an error then, not nil, unless the turn was in fact finished.
	//
	// If a call on t returns core.ErrParked, return that error. The turn runs
	// again, from the top and maybe on another runner, when what it waits for
	// has arrived.
	RunTurn(ctx context.Context, t Turn) error
	// Close frees the instance. It is called once, when the runner lets go of
	// the thread for whatever reason.
	Close() error
}

// Pauser is an optional interface of a Session. The runner calls Pause before
// it lets go of a thread that has no turn running: when the thread has been
// idle for Config.IdleTimeout, when the runner is full and gives an idle
// thread back, and when the runner stops. In the last case a turn that was
// running has been told to stop, and its RunTurn has returned. The refs Pause
// returns are stored under the lease, and the next Open, on any runner, gets
// them in Thread.Refs. If it returns an error, the refs stay as they were.
// Close follows in every case.
//
// ctx ends in time to store the refs before Config.PauseTimeout is over.
//
// Pause is not called after a crash, when the lease is lost, or when a turn
// parks: the refs from the last commit stand then. A runtime that needs
// fresher ones calls Step.SetRef during the turn.
type Pauser interface {
	Pause(ctx context.Context) (refs map[string]string, err error)
}

// Deleter is an optional interface of a Runtime. Deleted is called after a
// thread of the runtime was deleted, with the thread's last refs, so the
// runtime can clean up what it owns. It runs on any runner that offers the
// runtime, and can run more than once for the same thread: botcore repeats
// the notice until one call returns nil. If the runner still had an instance of
// the thread, it was closed first. th.LastSeq, th.Epoch and th.LeaseTTL are
// zero. ctx ends when the runner stops.
type Deleter interface {
	Deleted(ctx context.Context, th Thread) error
}

// Thread is what a runtime needs to open an instance.
type Thread struct {
	ID    core.ThreadID
	Scope core.Scope
	// Refs are the bot's refs, overlaid with the thread's own.
	Refs map[string]Ref
	// LastSeq is where the thread's log ends now.
	LastSeq int64
	// Epoch rises with each owner of the thread. Something outside botcore,
	// such as a sandbox, can use it to refuse an older owner.
	Epoch int64
	// LeaseTTL is how long botcore's lease on the thread lasts if the runner
	// doesn't renew it. The runner does so by itself. Zero means unknown.
	LeaseTTL time.Duration
}

// Ref is an opaque value a runtime saved with SetRef, and the log position it
// was committed at.
type Ref struct {
	Value string
	Seq   int64
}

// Effect says what a step does to the world, and so what botcore does when the
// step was interrupted and the turn runs again. Declare the strictest one that
// is true.
type Effect int

const (
	// Pure: the step can be repeated freely.
	Pure = Effect(wire.Pure)
	// Idempotent: the step can be repeated if it sends the same key, for which
	// there is Step.IdempotencyKey.
	Idempotent = Effect(wire.Idempotent)
	// Once: the step must never be repeated. If it was interrupted, a rerun
	// gets core.ErrOutcomeUnknown.
	Once = Effect(wire.Once)
)

// StepFunc does the work of a step. Its result is stored as JSON. ctx ends when
// the turn has to stop. s is only for use until the function returns.
type StepFunc func(ctx context.Context, s *Step) (any, error)

// Turn is all a runtime can touch while it runs a turn. Its methods are safe
// for concurrent use.
//
// Step, Ask, Spawn, Join and Steer are journaled: a rerun of the turn gets the
// stored result of those that finished. That is why each takes a key, which must
// be unique in the turn and the same on every run. Keys that start with "join/"
// are used by Join.
type Turn interface {
	ID() core.TurnID
	// Input is what was sent to the thread for this turn.
	Input() []core.Message
	// History reads the thread's log from after the given number up to where
	// it ends now. Use 0 to read from the start.
	History(ctx context.Context, after int64) iter.Seq2[core.Event, error]
	// Step runs fn and stores its result, or returns the result stored by an
	// earlier run without calling fn.
	//
	// If fn fails, a Once step stores the failure, so that every rerun fails in
	// the same way, and returns it as a *StepError. For the other effects
	// nothing is stored, and Step returns fn's own error.
	//
	// botcore can't store everything that JSON allows: a string must not have
	// a zero character. If it refuses what fn returned or added, text included,
	// or if that can't be encoded, the step fails. A Once step stores that failure
	// too, because its work was done. Once that work is done, Step waits until botcore
	// has stored the outcome or refused it, or the thread is lost, also if ctx ends
	// or the turn is cancelled. The text waits for a minute at most, and for a few
	// seconds if the turn has to stop. After that the step is stored without the end
	// of its text.
	//
	// The error matches core.ErrOutcomeUnknown if the step is a Once step that
	// began earlier and never reported back, or if fn failed after the runner
	// stood still for too long to keep the thread. Then nothing is stored.
	Step(ctx context.Context, key string, e Effect, fn StepFunc) (json.RawMessage, error)
	// Ask puts a question to the thread's clients and returns the answer. It
	// returns core.ErrParked if the turn stops to wait for it: return that from
	// RunTurn. If the runtime can't park, Ask blocks instead, and fails with a
	// *StepError when botcore's limit for that has passed without an answer.
	Ask(ctx context.Context, key string, q Question) (Answer, error)
	// Spawn starts a child thread and doesn't wait for it. It fails with
	// core.ErrDenied if the runner's token doesn't allow the child's runtime, and
	// with core.ErrLimitExceeded if the tree is at one of its limits. That is
	// stored: a rerun of the turn gets it again for the same key, even if there is
	// room by then. To try again, use a new key.
	Spawn(ctx context.Context, key string, c Child) (core.ThreadID, error)
	// Join waits until the child threads have finished and returns a result
	// for each. It needs a runtime that can park, and fails with
	// core.ErrInvalid otherwise: a turn that can't park gets each child's
	// result as the input of a new turn, with the role "child".
	Join(ctx context.Context, ids ...core.ThreadID) ([]ChildResult, error)
	// Steer returns the input that was sent to this turn as steer since the
	// last call, oldest first. It is journaled, so a rerun gets the same
	// messages at the same key. It returns nothing if there is none, or if
	// the runtime didn't declare Steer. Input that no call took before the
	// turn ended runs as the thread's next turn.
	Steer(ctx context.Context, key string) ([]core.Message, error)
	// SetResult sets what a parent's Join receives from this turn. It is
	// encoded as JSON and stored when the turn ends well, so v must not change after
	// the call. If it can't be encoded, the turn fails.
	SetResult(v any)
	// Send adds a job for the app's own workers, like Step.Send, that is stored
	// when the turn ends well. A turn that fails, is cancelled or is ended by
	// botcore sends none. If data can't be encoded as JSON, the turn fails.
	Send(queue, kind string, data any)
}

// Question is what Ask asks. Clients get it in an event of the type "question", whose data
// is {"key": the key of Ask, "question": {"text", "data"}}.
type Question struct {
	Text string `json:"text"`
	// Data is optional JSON for the client, such as the choices.
	Data json.RawMessage `json:"data,omitempty"`
}

// Answer is what a client answered, as JSON.
type Answer struct{ Data json.RawMessage }

// Decode stores the answer in the value v points to, as json.Unmarshal does.
func (a Answer) Decode(v any) error { return json.Unmarshal(a.Data, v) }

// Child describes a thread to spawn.
type Child struct {
	// Runtime names the child's runtime. Leave it empty if Bot is set.
	Runtime string
	// Bot names the child's bot, whose newest version gives the runtime and
	// the default refs.
	Bot string
	// Input is the text of the child's first turn, sent as the user.
	Input string
	// Refs are the only refs the child gets, besides its bot's.
	Refs map[string]string
}

// ChildResult is how a child thread's turn ended.
type ChildResult struct {
	Thread core.ThreadID
	// Result is the JSON of what the child passed to SetResult, or nil.
	Result json.RawMessage
	// Err is set if the child's turn failed or was cancelled. It matches
	// core.ErrCancelled in the second case.
	Err error
}

// StepError is the stored failure of a step. It is the same on every rerun, so
// it holds the message and not the original error.
type StepError struct{ Key, Message string }

func (e *StepError) Error() string { return "step " + e.Key + " failed: " + e.Message }

// Custom makes a Runtime out of one function, for agents that keep nothing
// between turns.
func Custom(name string, caps Capabilities, fn func(ctx context.Context, t Turn) error) Runtime {
	return custom{name: name, caps: caps, fn: fn}
}

type custom struct {
	name string
	caps Capabilities
	fn   func(ctx context.Context, t Turn) error
}

func (c custom) Name() string                                  { return c.name }
func (c custom) Capabilities() Capabilities                    { return c.caps }
func (c custom) Open(context.Context, Thread) (Session, error) { return c, nil }
func (c custom) RunTurn(ctx context.Context, t Turn) error     { return c.fn(ctx, t) }
func (c custom) Close() error                                  { return nil }
