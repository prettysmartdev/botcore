package model

import "time"

// ThreadStatus is what a thread is doing.
type ThreadStatus string

const (
	ThreadIdle    ThreadStatus = "idle"    // it has no unfinished turn
	ThreadQueued  ThreadStatus = "queued"  // a turn waits, and none is running or parked
	ThreadRunning ThreadStatus = "running" // a turn is running
	ThreadParked  ThreadStatus = "parked"  // a turn waits for an answer or for children
)

// StatusOfThread is the status of a thread whose head turn has the status head.
// The head turn is the running or parked one, else the oldest queued one. Empty is
// none.
func StatusOfThread(head TurnStatus) ThreadStatus {
	if head == "" {
		return ThreadIdle
	}
	return ThreadStatus(head)
}

// ThreadFilter says which threads to list: those that fit all that is set.
type ThreadFilter struct {
	Under    Scope
	Runtime  string
	Status   ThreadStatus
	IDPrefix string
}

// ThreadSummary is a thread as a list shows it.
type ThreadSummary struct {
	ID         string
	Scope      Scope
	Runtime    string
	Bot        string // empty without one
	BotVersion int
	Status     ThreadStatus
	Unfinished int // turns that have not ended
	// RuntimeVersion is what the head turn started on. Empty if it never did.
	RuntimeVersion string
	// QuestionOpen: an answer to a question of the head turn would be accepted.
	QuestionOpen bool
	Owner        string // who has the lease, empty when nobody has it
	LeaseExpired bool   // Owner's lease has run out
	CreatedAt    time.Time
	// ActiveAt is when the last event was stored or the last unfinished turn was
	// submitted, or CreatedAt.
	ActiveAt time.Time
}

// ConnectedRunner is a runner with a connection to some instance.
type ConnectedRunner struct {
	Owner    string // the name under which it owns threads
	Conn     string // names this one connection
	Instance string
	Token    string // the id of its token, empty for one that isn't stored
	Name     string // the id that it knows itself by
	Runtimes []OfferedRuntime
	Tenants  []string // nil means all
	MaxTurns int
	Protocol string
	// Held is how many threads take one of its slots. Only a list knows it.
	Held int
	// ConnectedAt and SeenAt are by the database's clock.
	ConnectedAt, SeenAt time.Time
}

// OfferedRuntime is a runtime that a runner serves.
type OfferedRuntime struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Replay  bool   `json:"replay"`
	Steer   bool   `json:"steer"`
	Park    bool   `json:"park"`
}
