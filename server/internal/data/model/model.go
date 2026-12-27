// Package model holds botcore's plain values and their pure rules. It is
// the only part of the data layer a frontend may use.
package model

import (
	"encoding/json"
	"net/url"
	"time"
)

// Lease is a runner's ownership of a thread. Every write by a runner
// carries one, and the store checks it in the write's own transaction.
type Lease struct {
	Thread string
	Epoch  int64
	Owner  string
}

// Effect says what a step does on a rerun.
type Effect int

const (
	EffectNone       Effect = iota // steps whose work botcore does, such as ask
	EffectPure                     // repeated
	EffectIdempotent               // repeated with the same key
	EffectOnce                     // never repeated: "outcome unknown"
)

// StepKind says who does a step's work.
type StepKind string

const (
	KindStep  StepKind = "step" // the runner, between begin and commit
	KindAsk   StepKind = "ask"
	KindSpawn StepKind = "spawn"
	KindJoin  StepKind = "join"
	KindSteer StepKind = "steer"
)

// StepState is where a step is in the journal.
type StepState string

const (
	StepBegun   StepState = "begun"
	StepDone    StepState = "done"    // Value holds the result
	StepFailed  StepState = "failed"  // Error holds the message; final
	StepUnknown StepState = "unknown" // a once step that never reported back; final
)

// TurnStatus is where a turn is in the queue.
type TurnStatus string

const (
	// TurnPending is a turn that an app has submitted in a transaction of its
	// own and that botcore has not put in the queue yet. No row of turns has it.
	TurnPending   TurnStatus = "pending"
	TurnQueued    TurnStatus = "queued"
	TurnRunning   TurnStatus = "running"
	TurnParked    TurnStatus = "parked"
	TurnDone      TurnStatus = "done"
	TurnFailed    TurnStatus = "failed"
	TurnCancelled TurnStatus = "cancelled"
)

// Ended reports whether the turn will never run again.
func (s TurnStatus) Ended() bool {
	return s == TurnDone || s == TurnFailed || s == TurnCancelled
}

// Capabilities are what a runtime declares.
type Capabilities struct {
	Replay bool
	Steer  bool
	Park   bool
}

// SubmitMode says what happens to input that arrives while a turn runs.
type SubmitMode string

const (
	// SubmitQueue makes a new turn, which runs after the ones before it.
	SubmitQueue SubmitMode = "queue"
	// SubmitSteer gives the input to the running turn if its runtime can
	// steer, and queues it otherwise.
	SubmitSteer SubmitMode = "steer"
)

// RoleChild is the role of a message that brings a child's result to a
// parent that can't park. The text is a ChildResult as JSON.
const RoleChild = "child"

// ChildKeyPrefix and the child's thread id are the submit key of such a
// turn. Clients can't use the prefix.
const ChildKeyPrefix = "child/"

// JobKeyPrefix starts the key of a turn that came from an app's job queue.
const JobKeyPrefix = "job/"

// JobKey is the key of the turn that a job becomes. A job's id is unique in its
// queue only, so the bridge and the queue are in the key, escaped so that
// neither can hold the slash that ends it.
func JobKey(bridge, queue, id string) string {
	return JobKeyPrefix + url.PathEscape(bridge) + "/" + url.PathEscape(queue) + "/" + id
}

// Message is one piece of input to a turn.
type Message struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

// Thread is one conversation with one agent.
type Thread struct {
	ID       string
	Scope    Scope
	Labels   map[string]string
	Runtime  string
	ParentID string // empty for a root
	RootID   string // its own id for a root
	Depth    int    // 0 for a root
	LastSeq  int64
	Epoch    int64
	Owner    string // empty when nobody holds it
}

// Turn is one unit of work sent to a thread.
type Turn struct {
	ID       string
	ThreadID string
	// N orders the turns of a thread, in the order they were stored.
	N               int64
	Key             string
	Input           []Message
	Status          TurnStatus
	Attempts        int
	RuntimeVersion  string // set when the turn first starts
	CanPark         bool   // the capabilities of the runtime that started it
	CanSteer        bool
	Epoch           int64 // the thread's epoch when the turn last started; 0 if that was taken back
	CancelRequested bool
	// Resume is set on a parked turn once something it may wait for has
	// happened.
	Resume bool
	// Trace is the trace context that the turn's spans go under, as package
	// telemetry writes it. Empty if there is none. Nothing is decided by it.
	Trace  string
	Result json.RawMessage
	Error  string
	// Refused is set for a submit in an app's own transaction whose thread was
	// deleted before the input got to the queue. No row of turns has it. The
	// status is TurnFailed then, and Error says why.
	Refused bool
}

// Step is one row of a turn's journal.
type Step struct {
	TurnID   string
	Key      string
	Kind     StepKind
	Effect   Effect
	State    StepState
	Attempts int // how many times it began
	// Epoch is the thread's epoch when the step last began. A step that
	// begins again under the same epoch is the same runner asking twice.
	Epoch int64
	// TextEnd is how many bytes of text this attempt has stored.
	TextEnd int64
	Value   json.RawMessage
	Error   string
}

// Final reports whether the step has a stored outcome.
func (s Step) Final() bool { return s.State != StepBegun }

// AnswerRefusal is why an answer is not taken. It is empty for one that is.
type AnswerRefusal string

const (
	AnswerAnswered  AnswerRefusal = "answered"   // the question had an answer
	AnswerExpired   AnswerRefusal = "expired"    // nobody answered in time
	AnswerTurnEnded AnswerRefusal = "turn_ended" // the turn that asked has ended
)

// NewEvent is an event before it has a number.
type NewEvent struct {
	Type string
	ID   string
	Data json.RawMessage
}

// Event is one entry in a thread's log.
type Event struct {
	ThreadID string
	Seq      int64
	TurnID   string
	StepKey  string
	Type     string
	ID       string
	Data     json.RawMessage
	Time     time.Time
}

// The event types botcore writes itself.
const (
	EventTurnStarted    = "turn.started"     // {"attempt":n,"input":[Message]}
	EventTurnRequeued   = "turn.requeued"    // {"attempt":n}; that start is undone, and the turn waits for another
	EventTurnSteered    = "turn.steered"     // {"key":k,"input":[Message]}
	EventTurnParked     = "turn.parked"      // {"on":"ask"|"join","key":k}
	EventTurnEnded      = "turn.ended"       // {"status":s,"result":json,"error":msg}
	EventStepRetried    = "step.retried"     // {"attempt":n}; text of the step from earlier attempts is void
	EventStepUnknown    = "step.unknown"     // {}
	EventStepText       = "step.text"        // {"attempt":n,"offset":n,"text":s}; the offset is in bytes
	EventQuestion       = "question"         // {"key":k,"question":json}
	EventExpired        = "question.expired" // {"key":k,"error":msg}; nobody answered in time
	EventAnswer         = "answer"           // {"key":k,"answer":json}
	EventChildSpawned   = "child.spawned"    // {"key":k,"thread_id":id}
	EventChildrenJoined = "child.joined"     // {"results":[ChildResult]}
)

// Ref is an opaque value a runtime saved, and where the log was then.
type Ref struct {
	Value string `json:"value"`
	Seq   int64  `json:"seq"`
}

// MaxRefBytes is the largest ref value.
const MaxRefBytes = 4 << 10

// Bot is one version of a shared definition that threads start from.
type Bot struct {
	Name    string
	Version int
	Runtime string
	Refs    map[string]string
}

// Deletion is a deleted thread whose runtime has not confirmed yet that it
// cleaned up.
type Deletion struct {
	ID      int64
	Take    string // names the last time that it was handed out
	Thread  string
	Runtime string
	Scope   Scope
	Refs    map[string]Ref // the bot's overlaid with the thread's, at the end
}

// OutboxJob is something to send after a commit.
type OutboxJob struct {
	Queue string
	Kind  string
	Data  json.RawMessage
}

// OutboxEntry is a stored job that nobody has accepted yet.
type OutboxEntry struct {
	// ID is the job's own, and the same on every delivery.
	ID       string
	Thread   string
	Turn     string
	Attempts int // how many times it was taken, this one included
	OutboxJob
}

// ChildResult is what a parent hears of one child: the outcome of the turn
// the spawn gave it.
type ChildResult struct {
	ThreadID string          `json:"thread_id"`
	Status   TurnStatus      `json:"status"`
	Result   json.RawMessage `json:"result,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// Limits on a tree of threads.
type TreeLimits struct {
	Depth    int // levels, the root included
	Children int // unfinished ones per parent
	Threads  int // unfinished ones per tree
}

// DefaultTreeLimits are the limits in design.md.
var DefaultTreeLimits = TreeLimits{Depth: 4, Children: 64, Threads: 256}
