// Package lease works out the times that keep a sandbox from outliving its
// owner. They nest: the runner stops relying on botcore's lease before botcore
// gives the thread to someone else, awman's lease on the sandbox runs out
// after that and still inside botcore's, and awman needs a moment to stop the
// sandbox once its lease is over.
package lease

import (
	"fmt"
	"time"
)

const (
	// Margin is what the runner leaves between the end of awman's lease and the
	// end of botcore's: the time awman may take to have the sandbox gone, and as
	// much again for clocks and a slow answer.
	Margin = 4 * time.Second
	// Stopping is how long awman may take to have a sandbox gone once its lease
	// is over.
	Stopping = 2 * time.Second
	// Renew is how often the runner renews awman's lease.
	Renew = 2 * time.Second
	// ShortestAwman is the shortest lease that awman gives.
	ShortestAwman = 2 * time.Second
	// Shortest is the shortest lease of botcore that leaves room for all that.
	Shortest = 3 * (Margin + ShortestAwman)
	// Variable is the setting of botcore that sets its lease's length.
	Variable = "BOTCORE_LEASE_TTL"
)

// Times are the times for one length of botcore's lease, each counted from the
// last renewal of botcore's lease that worked.
type Times struct {
	// Botcore is the length of botcore's lease.
	Botcore time.Duration
	// Rely is for how long the runner relies on botcore's lease, and renews
	// awman's: two thirds of the lease, as the SDK has it.
	Rely time.Duration
	// Awman is the length of awman's lease, and Renew how often it is renewed.
	Awman, Renew time.Duration
	// Expired is when awman's lease has run out at the latest: Rely and Awman.
	Expired time.Duration
	// Gone is when the sandbox is gone at the latest. It is before Botcore.
	Gone time.Duration
}

// For works out the times for a lease of botcore. It fails if the lease is too
// short for a sandbox to be gone before another runner can have the thread.
func For(botcore time.Duration) (Times, error) {
	if botcore < Shortest {
		return Times{}, fmt.Errorf("botcore's lease is %s, and a sandbox can only be stopped in time with %s or more: raise %s",
			botcore, Shortest, Variable)
	}
	rely := botcore * 2 / 3
	awman := botcore - rely - Margin
	t := Times{
		Botcore: botcore, Rely: rely, Awman: awman, Renew: min(Renew, awman/2),
		Expired: rely + awman, Gone: rely + awman + Stopping,
	}
	return t, nil
}
