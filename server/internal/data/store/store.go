// Package store is the Store interface: everything that is one
// transaction. All SQL, and every difference between databases, is in the
// implementations below it.
//
// Rules every implementation keeps:
//
//   - Fencing. The only way to append an event, write the journal, save a
//     ref, spawn a child, write the outbox or change a turn that has an
//     owner is a method on Fenced. Fenced locks the thread's row where id,
//     epoch and owner match. No row is model.ErrLeaseLost and the whole
//     transaction rolls back.
//   - One writer per log. Submit, Answer, Cancel and Delete never append
//     to events.
//   - Lock order. A transaction that touches several threads locks the
//     deepest first, and threads of one depth in id order.
//   - Time. Leases and ready times use the database's clock.
//   - Outages. A failure to reach the database, a connection it closed, a
//     serialisation failure or a deadlock is returned wrapped in
//     model.ErrUnavailable, so callers know a retry may work.
//   - Waking. An operation that makes a thread ready calls the queue's
//     Wake, in the transaction if the driver shares it and after the
//     commit if not. A failed Wake after a commit is ignored: the sweep
//     finds the thread.
//
// A thread is claimable when ready_at <= now and it has no owner or its
// lease has run out. ready_at is null when the thread has nothing to do.
// It stays set while a turn runs, so a thread whose runner died becomes
// claimable when the lease runs out.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Store holds all state and enforces ownership.
type Store interface {
	// SetQueue names the queue that Wake goes to. It is called once,
	// before any other method. Without it, nothing is woken.
	SetQueue(q driver.Queue)

	// CreateThread stores a root thread. With Bot set and Runtime empty,
	// the newest version of that bot gives the runtime; an unknown bot is
	// model.ErrNotFound.
	CreateThread(ctx context.Context, t NewThread) (model.Thread, error)

	// Submit queues a turn and makes the thread ready. With a key that the
	// thread has seen, it changes nothing and returns the first turn and
	// false. If the thread already has maxQueued turns that have not
	// ended, it is model.ErrBusy.
	Submit(ctx context.Context, thread string, input []model.Message, key string, maxQueued int) (model.Turn, bool, error)

	// Answer stores the answer to a question as a signal and makes the
	// thread ready. The question is the ask step (turn, key), which must
	// exist on that thread, else model.ErrNotFound. Only the first answer
	// is stored; a later one returns false, and so does an answer to a
	// question whose turn has ended.
	Answer(ctx context.Context, thread, turn, key string, answer json.RawMessage) (bool, error)

	// Cancel marks turns that have not ended as cancel-requested, stores a
	// cancel signal for each, marks their threads for settling and makes
	// them ready. It ends nothing itself. It returns the marked turns that
	// are running under a live lease, so their runners can be told.
	Cancel(ctx context.Context, target CancelTarget) ([]RunningTurn, error)

	// Delete removes a thread and everything it owns. A thread with
	// children is model.ErrHasChildren unless tree is set, which removes
	// every thread below it too. If the removed thread has a parent, the
	// parent is made ready, so a join that waits for it wakes up.
	Delete(ctx context.Context, thread string, tree bool) error

	// Events reads a page of a thread's log after a sequence number, and
	// where the log ends now. An unknown thread is model.ErrNotFound.
	Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error)

	// Ready lists claimable threads in two groups, each of at most limit.
	//
	// Runnable threads: the runtime is in runtimes, and the head turn has
	// not started on another version of it (an empty version on either
	// side matches any). Oldest ready first, at most perTenant for each
	// tenant, with the tenants in random order. A thread nobody here can
	// run is not listed, so it can't crowd out its tenant's other threads.
	//
	// Threads that need the engine itself: marked for settling, or still
	// owned by a runner whose lease ran out. They are listed whatever
	// their runtime and don't count against perTenant.
	//
	// Rows another transaction is claiming are skipped, not waited for.
	Ready(ctx context.Context, runtimes []RuntimeVersion, limit, perTenant int) ([]driver.Wake, error)

	// Peek reads what the dispatcher needs to pick a runner, without a
	// lock. It may be stale by the time of the claim.
	Peek(ctx context.Context, thread string) (Peeked, error)

	// Claim takes the thread for owner if it is claimable: it raises the
	// epoch, sets the owner and the lease, and clears the settle mark, in
	// one statement that skips a locked row. It returns nil if the thread
	// is not claimable or another transaction has it.
	Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error)

	// Renew extends each lease that still matches, and reports for each
	// whether it is lost and whether its running turn is cancel-requested.
	Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]LeaseState, error)

	// Held counts the threads an owner holds under a live lease.
	Held(ctx context.Context, owner string) (int, error)

	// Fenced runs fn in one transaction under the lease. If fn returns an
	// error, nothing is stored.
	Fenced(ctx context.Context, l model.Lease, fn func(Fenced) error) error

	// FencedTree is Fenced, and it locks the thread's children before the
	// thread itself, so fn may call CancelChildren.
	FencedTree(ctx context.Context, l model.Lease, fn func(Fenced) error) error
}

// Fenced is one transaction under a lease. Every method that takes a turn
// refuses one that belongs to another thread with model.ErrNotFound.
type Fenced interface {
	// Thread is the thread as it was when the transaction locked it.
	Thread() model.Thread

	// HeadTurn is the turn the thread should work on: the running or
	// parked one if there is one, else the oldest queued. Nil if none.
	HeadTurn(ctx context.Context) (*model.Turn, error)
	Turn(ctx context.Context, id string) (model.Turn, error)
	// CancelledTurns lists the thread's queued turns that are
	// cancel-requested, oldest first.
	CancelledTurns(ctx context.Context) ([]model.Turn, error)

	// StartTurn sets the turn running, counts the attempt, and stores the
	// runtime version and whether it can park. It returns the attempts so
	// far, this one included.
	StartTurn(ctx context.Context, turn, runtimeVersion string, canPark bool) (int, error)
	// ParkTurn sets a running turn parked and its attempts to zero.
	ParkTurn(ctx context.Context, turn string) error
	// EndTurn stores the turn's final status, result and error.
	EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error

	// Step reads a journal row. Nil if the step never began.
	Step(ctx context.Context, turn, key string) (*model.Step, error)
	// PutStep inserts or replaces a journal row.
	PutStep(ctx context.Context, s model.Step) error

	// Append adds events to the log with the next numbers, and returns the
	// last number.
	Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error)
	// SaveRefs stores refs at the log's current position. A value over
	// model.MaxRefBytes is model.ErrInvalid.
	SaveRefs(ctx context.Context, refs map[string]string) error
	// Refs are the bot's default refs overlaid with the thread's.
	Refs(ctx context.Context) (map[string]model.Ref, error)
	// Outbox stores jobs to send after the commit.
	Outbox(ctx context.Context, turn string, jobs []model.OutboxJob) error

	// TakeAnswer returns the stored answer to the question (turn, key) and
	// marks its signal used. False if there is none yet.
	TakeAnswer(ctx context.Context, turn, key string) (json.RawMessage, bool, error)

	// TreeSize counts the thread's children and the threads in its tree.
	TreeSize(ctx context.Context) (children, threads int, err error)
	// Spawn creates a child thread one level deeper, with the parent's
	// scope and labels, the given refs, and one queued turn, and makes it
	// ready. It records which of the parent's turns spawned it.
	Spawn(ctx context.Context, c NewChild) (model.Thread, error)
	// Children reports, for each id, the turn its spawn gave it. A child
	// that this thread spawned and that has since been deleted is reported
	// as cancelled, with an error that says so. Any other id that is not a
	// child of this thread is model.ErrInvalid.
	Children(ctx context.Context, ids []string) ([]model.ChildResult, error)
	// CancelChildren does what Store.Cancel does, for every thread the
	// given turn spawned. It needs FencedTree.
	CancelChildren(ctx context.Context, turn string) error
	// NotifyParent, on a child, stores a "child finished" signal for the
	// parent and makes the parent ready. On a root it does nothing.
	NotifyParent(ctx context.Context, turn string) error

	// Release gives the thread up: no owner, no lease. With ready, the
	// thread stays claimable now; without, it has nothing to do until
	// something makes it ready.
	Release(ctx context.Context, ready bool) error
}

// NewThread is a root thread to create.
type NewThread struct {
	Scope   model.Scope
	Labels  map[string]string
	Runtime string
	Bot     string
}

// NewChild is a child thread to spawn.
type NewChild struct {
	Turn    string // the parent's turn
	Key     string // the spawn step's key
	Runtime string
	Input   []model.Message
	Refs    map[string]string
}

// CancelTarget names what to cancel. Exactly one field is set.
type CancelTarget struct {
	Turn   string
	Thread string // every turn of the thread that has not ended
	Tree   string // the same, for the thread and every thread below it
}

// RunningTurn is a turn running under a live lease.
type RunningTurn struct {
	Thread string
	Turn   string
	Owner  string
}

// Peeked is what the dispatcher needs to know about a thread.
type Peeked struct {
	Runtime string
	// The version the head turn started on, if it has started.
	RuntimeVersion string
	// The thread is marked for settling: a cancel is waiting.
	Settle bool
	// The thread has an owner, whether or not the lease is still live.
	Owned bool
	// The owner, and whether its lease has run out.
	Owner        string
	LeaseExpired bool
}

// RuntimeVersion names a runtime, at one version, that an instance can
// hand work to.
type RuntimeVersion struct {
	Name    string
	Version string
}

// LeaseState is the answer to one renewal.
type LeaseState struct {
	Thread string
	Lost   bool
	// The running turn, if it is cancel-requested.
	CancelledTurn string
}
