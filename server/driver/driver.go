// Package driver is the contract a queue driver outside the server
// implements. It holds no behaviour. A change here breaks every driver, so
// it is treated like a change to the schema.
package driver

import (
	"context"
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
	Wake(ctx context.Context, tx Tx, w Wake) error

	// Run calls next on at most n goroutines until ctx ends. next returns
	// nil if there was nothing to do. On an error, the driver delivers the
	// wake again.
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

// Tx is the store's transaction. Driver returns the pgx.Tx or *sql.Tx
// underneath, for libraries that accept one.
type Tx interface{ Driver() any }
