// Package core holds the types every part of the botcore SDK shares: ids,
// scopes, messages, events and the typed errors.
package core

import (
	"encoding/json"
	"time"
)

// ThreadID identifies a thread: one conversation with one agent.
type ThreadID string

// TurnID identifies a turn: one unit of work sent to a thread.
type TurnID string

// Scope is a thread's ordered path of tenancy tiers. The first tier is the
// tenant.
type Scope []string

// Message is one piece of input to a turn.
type Message struct {
	// Role says who is speaking, for example "user".
	Role string `json:"role"`
	Text string `json:"text"`
}

// Event is one entry in a thread's append-only log.
type Event struct {
	Thread ThreadID `json:"thread"`
	// Seq is the event's place in the thread's log. The numbers have no gaps.
	Seq  int64  `json:"seq"`
	Turn TurnID `json:"turn,omitempty"`
	// StepKey is the step that wrote the event, or empty if none did.
	StepKey string `json:"step_key,omitempty"`
	// Type is botcore's own when it starts with "turn.", "step.", "question",
	// "answer" or "child.". Every other type belongs to the runtime. Readers
	// should pass over types they don't know.
	Type string `json:"type"`
	// ID is the runtime's own id for the event, such as a message id. It may
	// be empty.
	ID string `json:"id,omitempty"`
	// Data is JSON. It is nil if the event carries none.
	Data json.RawMessage `json:"data,omitempty"`
	Time time.Time       `json:"time"`
}
