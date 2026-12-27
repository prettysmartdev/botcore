package store

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Gauging is how much there is of what an operator watches.
type Gauging interface {
	// Depths reads it for the whole database, without a lock. It takes longer the more
	// is unfinished, and not the more has been done, so it is for now and then.
	// The most tenants with the most of something are named, and the others are added
	// up under an empty name. The numbers need not be of one moment.
	Depths(ctx context.Context, most int) (Depths, error)
}

// Depths is what Gauging reads.
type Depths struct {
	// Unfinished counts the turns that haven't ended, by tenant and status. A tenant
	// or a status without any is left out.
	Unfinished []TenantTurns
	// Ready is, for each tenant that has threads which a runner could take now, how
	// long the first of them has waited for one: since it was ready, or since the lease
	// of its last runner ran out.
	Ready []TenantWait
	// Runtimes says how much each runtime has to do, also of one that has nothing now.
	// One has a name if a runner token that isn't revoked names it, or if a runner that
	// is connected offers it: clients can make up others. DepthsRuntimes have one at
	// most, those of tokens first. The others are added up under an empty name.
	Runtimes []RuntimeLoad
	// Inbox are the rows that wait to be decided, and Outbox all jobs that nobody has
	// accepted yet. DepthsMost of the outbox are counted at most, the oldest ones.
	Inbox, Outbox Backlog
	Generation    int64
	// FeedHeld is the age of the oldest open transaction that may store events, and
	// zero without one. It is nil if the database has no such thing, or if this role
	// may not see it.
	FeedHeld *time.Duration
}

// TenantTurns counts a tenant's turns with a status.
type TenantTurns struct {
	Tenant string
	Status model.TurnStatus
	Turns  int
}

// TenantWait is how long something of a tenant's has waited.
type TenantWait struct {
	Tenant string
	Waited time.Duration
}

// RuntimeLoad counts the threads of a runtime. Each runs one turn at a time.
type RuntimeLoad struct {
	Runtime string
	// Ready are those that a runner could take now, and Oldest is how long the first of
	// them has waited, counted as in Depths.Ready.
	Ready  int
	Oldest time.Duration
	// Running are those with a turn that a runner has.
	Running int
}

// DepthsRuntimes is how many runtimes have a name in Depths.
const DepthsRuntimes = 600

// Backlog is how many rows wait, and how long the oldest one has.
type Backlog struct {
	Rows   int
	Oldest time.Duration
}

// DepthsMost is how much of the outbox Depths looks at. It is all that nobody ends
// but a bridge, which can be away for days.
const DepthsMost = 100000
