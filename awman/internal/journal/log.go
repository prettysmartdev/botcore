// Package journal answers aw's journal protocol, version 1: before each model
// and tool call of a run aw asks whether the call may run, and after it gives
// the output. Package journal decides which calls of a run that was started
// again are replayed, run again or refused, so that none is done twice that must not
// be. The protocol is in docs/10-journal-protocol.md of aw's repository.
//
// The package stores nothing itself. All that has to last goes through a Log,
// one for each attempt of a run, and the package knows neither botcore nor awman.
package journal

import (
	"context"
	"encoding/json"
	"errors"
)

// Kind says what a call is of. A key belongs to its kind: a model call and a
// tool call with the same key are two calls.
type Kind string

const (
	Model Kind = "model"
	Tool  Kind = "tool"
)

// Effect says whether a tool call can be repeated. Whatever a tool declares that
// isn't one of these counts as Once.
type Effect string

const (
	// Pure: the call only reads.
	Pure Effect = "pure"
	// Idempotent: the call can be repeated as long as nothing else was done
	// since.
	Idempotent Effect = "idempotent"
	// Once: the call must never be repeated.
	Once Effect = "once"
)

// Stricter reports whether a call with the effect e may be repeated less
// often than one with the effect o.
func (e Effect) Stricter(o Effect) bool { return e.rank() > o.rank() }

func (e Effect) rank() int {
	switch e {
	case Pure:
		return 0
	case Idempotent:
		return 1
	default:
		return 2
	}
}

// ErrUnknown is why a call is abandoned that aw was told `unknown` of: nobody
// knows whether it took effect, and no output of it is taken any more.
var ErrUnknown = errors.New("the outcome of the call is unknown")

// ErrEnded is why a call is abandoned that had no output when its attempt
// ended. It is also the error of every request after that.
var ErrEnded = errors.New("this attempt of the run has ended")

// Log is where the journal of one attempt is kept. An attempt has one Log and
// one token. Its methods have to be safe for concurrent use.
//
// The context of a call ends with the attempt, and not with the request it is
// for: aw sends an `end` again while the first is still being stored. An error
// is answered with a 500 that doesn't say what it was, but for a *Refusal,
// which is passed on as it is. JSON that a Log is given may be kept, and must
// not be changed.
type Log interface {
	// Asked records what a tool call asks, and returns what was recorded before.
	//
	// The first time a key is asked for in the run, in any attempt, it records
	// now, with Ended set by the Log, and returns that with first true. After
	// that, was is the first record, and first is false. Only Effect can change:
	// if now has a stricter one, that is recorded too, and returned from the
	// next time on, because the tool may do its work under it now. A Log that
	// can't do that has to answer Unknown when such a call is opened.
	//
	// What it records is durable before it returns.
	Asked(ctx context.Context, key string, now Asked) (was Asked, first bool, err error)
	// Ended is how many outputs of tool calls the run has stored by now. That
	// includes those of earlier attempts that this one has not asked for yet.
	Ended() int
	// Open begins a call that isn't open in this attempt. See Opened.
	Open(ctx context.Context, r Request) (Opened, error)
	// History is the conversation before this run, as the exact bytes that were
	// answered the first time that the run asked, in any attempt.
	History(ctx context.Context) ([]json.RawMessage, error)
}

// Asked is what is recorded of a tool call when it first begins.
type Asked struct {
	// Name is the tool's.
	Name string
	// Arguments is a hash of their value: two that differ only in how they
	// are written have the same one.
	Arguments Hash
	Effect    Effect
	// Ended is what Log.Ended was at that time. Only the Log sets it.
	Ended int
}

// Request is a call that is about to begin.
type Request struct {
	Kind Kind
	Key  string
	// Effect is the recorded one, by which the call goes. It is empty for a
	// model call.
	Effect Effect
	// Input is the `input` as aw sent it.
	Input json.RawMessage
	// Asks is what a model call asks. It is nil for a tool call.
	Asks *Question
}

// Question is what a model call asks. aw sends what this attempt hasn't had
// yet, and names the rest.
type Question struct {
	Names Names
	// New are the messages that came with the call. They follow each other, and
	// the first follows the message that its Before names, which came with an
	// earlier call or was in the history. An attempt that has just begun gets
	// all of them again.
	New []Message
	// System and Tools are nil when aw left them out.
	System, Tools json.RawMessage
}

// Names are the hashes of the parts of what a model call asks.
type Names struct {
	// Messages names the whole conversation, by the protocol's chain.
	Messages Hash
	// System and Tools are over the bytes that aw sent.
	System, Tools Hash
	// Params and Meta are over their values.
	Params, Meta Hash
}

// Message is one message of a conversation.
type Message struct {
	// Name names the conversation up to this message, and Before the one
	// without it. That is 32 zero bytes for the first.
	Name, Before Hash
	// JSON has a reference in place of each result that is stored in this run,
	// as aw sent it.
	JSON json.RawMessage
}

// Decision is how a Log opens a call.
type Decision int

const (
	// Run: the call may run. It is durable that it began, before Open returns.
	Run Decision = iota + 1
	// Replay: the call has an output.
	Replay
	// Unknown: the call can't run again and has no output. That is a Once call
	// that began before, or one whose output could not be stored. It is for
	// tool calls only.
	Unknown
)

// Opened is the answer to Log.Open.
type Opened struct {
	Decision Decision
	// Call is set for Run. What becomes of the call is told to it.
	Call Call
	// Output is set for Replay, and is what Call.Store was given.
	Output Output
}

// Output is what came of a call.
type Output struct {
	// Asked is what the output of a model call answers. A replay goes by its
	// Messages. It is zero for a tool call.
	Asked Names
	// JSON is the `output` as aw sent it. A replay has to give back these
	// bytes.
	JSON json.RawMessage
}

// Call is a call that was let through to run. Its methods are never called at
// the same time.
type Call interface {
	// Ask says that a model call was asked again with another conversation while
	// it was open. The output may be the answer to either, and Output.Asked
	// says which. If it fails, the call goes on with the ones it had.
	Ask(ctx context.Context, r Request) error
	// Store stores the output. For a model call it returns once it is stored. For
	// a tool call it returns once `end` may be answered, which can be earlier:
	// the protocol says when. If it fails it can be called again, only with the
	// same output. After it succeeded, nothing else is called.
	Store(ctx context.Context, o Output) error
	// Abandon says that no output will come, because of ErrUnknown or ErrEnded,
	// or because the call is about to be opened again after Store failed.
	// Nothing is called after it.
	//
	// After ErrUnknown, Open answers Unknown for the call, in every attempt and
	// whatever its recorded effect is.
	Abandon(reason error)
}
