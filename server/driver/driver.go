// Package driver is the contract a queue driver outside the server
// implements. It holds no behaviour. A change here breaks every driver, so
// it is treated like a change to the schema.
package driver

import (
	"context"
	"encoding/json"
	"time"
)

// Queue tells botcore which thread to look at next. It never decides who
// runs a thread. The store's lease does that.
type Queue interface {
	// Wake records that a thread may have work at or after w.At, in the
	// store's transaction where the driver can join it. Where it can't,
	// tx is nil and the call comes after the commit. A driver that is given
	// a tx writes to the store's database through nothing else: SQLite lets
	// one transaction write at a time, so another would wait for this one.
	// A driver that can't delay never gets a w.At in the future.
	Wake(ctx context.Context, tx Tx, w Wake) error

	// Run calls next on at most n goroutines until ctx ends. next returns
	// nil if there was nothing to do. On an error, the driver delivers the
	// wake again. A driver may lose a wake, repeat it or deliver it late:
	// botcore sweeps over the ready threads besides, and a wake with nothing
	// behind it does no harm. Run returns nil once ctx has ended and every
	// call to next has returned.
	Run(ctx context.Context, n int, next Next) error

	Info() QueueInfo
}

// Next looks at one thread.
type Next func(context.Context, Wake) error

// Wake says a thread may have work.
type Wake struct {
	Thread   string
	Tenant   string    // for fairness, where the driver has any
	Priority int       // lower runs first
	At       time.Time // zero means now
}

// QueueInfo describes a driver.
type QueueInfo struct {
	Name     string
	SharesTx bool // else Wake is called after the commit
	Delays   bool // else the store's own timer sends the wake
}

// Bridge connects the job queues of an app with botcore. A job that arrives
// becomes a turn, and a job that a runner added to a step or to the end of a
// turn goes to the app's workers.
type Bridge interface {
	// Receive takes the jobs of a queue and calls fn for each, until ctx
	// ends. It takes one at a time unless the app wants otherwise, because
	// several at once can be stored out of order.
	//
	// Where the queue's tables are in the store's database, Receive opens a
	// transaction, takes the job in it, calls fn with it and commits: then
	// the job is gone exactly if the turn is stored. Where they aren't, tx is
	// nil, fn has committed when it returns, and the job is removed after
	// that. If fn fails, the same job comes again with the same ID, for as
	// long as the queue's own rules on retries say.
	Receive(ctx context.Context, queue string, fn OnJob) error

	// Send queues a job for the app's workers. It comes from the outbox,
	// after the commit that caused it, and again with the same ID until it
	// returns nil once. So the ID is what the queue tells repeats by.
	//
	// If the bridge shares the store's transaction, tx is the one that
	// removes the outbox entry, and Send writes through nothing else: then
	// the job is stored exactly once. Else tx is nil.
	//
	// Send must end with ctx, which gives it a limited time, and it is called
	// for several queues at once. With a tx it should be quick: on SQLite,
	// everything botcore writes waits for it.
	Send(ctx context.Context, tx Tx, queue string, j Job) error

	Info() BridgeInfo
}

// OnJob turns a job into a turn, in tx or, if that is nil, in a transaction
// of its own.
type OnJob func(ctx context.Context, tx Tx, j Job) error

// Job is a job of an app's queue.
type Job struct {
	// ID is unique in the queue, and the same each time the job comes. The
	// turn that a job becomes has a key made of the bridge's name, the queue
	// and this.
	ID   string
	Kind string // for queues whose workers go by it
	Data json.RawMessage
}

// BridgeInfo describes a bridge.
type BridgeInfo struct {
	// Name tells a bridge from the others of a deployment. It is a part of the
	// turns' keys, so it must not change.
	Name     string
	SharesTx bool // Send joins the store's transaction
}

// Tx is a transaction on the store's database. Driver returns the pgx.Tx or
// *sql.Tx underneath, for libraries that accept one.
type Tx interface{ Driver() any }
