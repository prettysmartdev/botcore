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
	// Renew is how often the runner renews awman's lease, or more often if that is
	// not three times in the lease's length.
	Renew = 2 * time.Second
	// ShortestAwman is the shortest lease that awman gives, and Longest the
	// longest.
	ShortestAwman = 2 * time.Second
	Longest       = 10 * time.Minute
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
	// Answer is how long awman may take to answer a renewal. There is time for
	// another one after it before the lease has run out: awman writes a renewal to its
	// disk before it answers, and a disk that is busy for a moment ends no turn.
	Answer time.Duration
	// Expired is when awman's lease has run out at the latest: Rely and Awman.
	Expired time.Duration
	// Gone is when the sandbox is gone at the latest. It is before Botcore.
	Gone time.Duration
}

// Rule has the times that don't depend on the length of botcore's lease. Only a
// test with a stand-in for awman has another one than Default.
type Rule struct {
	// Margin, Stopping, Renew and ShortestAwman are what the constants of the
	// same names are in Default.
	Margin, Stopping, Renew, ShortestAwman time.Duration
}

// Default is the rule for a real awman.
var Default = Rule{Margin: Margin, Stopping: Stopping, Renew: Renew, ShortestAwman: ShortestAwman}

// Shortest is the shortest lease of botcore that leaves room for the rule.
func (r Rule) Shortest() time.Duration { return 3 * (r.Margin + r.ShortestAwman) }

// For works out the times for a lease of botcore. It fails if the lease is too
// short for a sandbox to be gone before another runner can have the thread.
func For(botcore time.Duration) (Times, error) { return Default.For(botcore) }

// For is the same for a rule.
func (r Rule) For(botcore time.Duration) (Times, error) {
	if botcore < r.Shortest() {
		return Times{}, fmt.Errorf("botcore's lease is %s, and a sandbox can only be stopped in time with %s or more: raise %s",
			botcore, r.Shortest(), Variable)
	}
	rely := botcore * 2 / 3
	// awman gives no lease that is longer than Longest, and a shorter one only
	// ends earlier.
	awman := min(botcore-rely-r.Margin, Longest)
	t := Times{
		Botcore: botcore, Rely: rely, Awman: awman, Renew: min(r.Renew, awman/3), Answer: awman / 2,
		Expired: rely + awman, Gone: rely + awman + r.Stopping,
	}
	return t, nil
}

// awman's epoch has botcore's in its upper part and a count in the lower one. A
// runner that holds a thread takes a lease of awman for each turn, and awman
// wants a higher epoch for each lease. With the count below botcore's epoch, a
// later owner in botcore is always the higher one in awman, whatever the count
// of the earlier one was.
const (
	// countBits is the size of the count: about a million leases for each time
	// that botcore gives the thread to a runner.
	countBits = 20
	// MaxCount is the highest count.
	MaxCount = 1<<countBits - 1
	// maxOwner is the highest epoch of botcore that fits into what awman takes,
	// which is 53 bits.
	maxOwner = 1<<(53-countBits) - 1
)

// Epoch is awman's epoch for the count-th lease under an epoch of botcore. The
// count starts at 1.
func Epoch(botcore int64, count uint64) (uint64, error) {
	switch {
	case botcore < 0 || botcore > maxOwner:
		return 0, fmt.Errorf("botcore's epoch of the thread is %d, and awman's leases have room for 0 to %d", botcore, maxOwner)
	case count < 1 || count > MaxCount:
		return 0, fmt.Errorf("the runner has taken %d leases of awman since it has the thread, which is all there are: it has to give the thread up", MaxCount)
	}
	return uint64(botcore)<<countBits | count, nil
}

// Split is the reverse of Epoch.
func Split(epoch uint64) (botcore int64, count uint64) {
	return int64(epoch >> countBits), epoch & MaxCount
}
