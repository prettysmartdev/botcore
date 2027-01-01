// Package times has the times of awman's lease for the kill tests. botcore's lease is a
// few seconds long there, which leaves no room for those of a real awman.
package times

import (
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/lease"
)

// Rule is what the runner of the kill tests has in place of lease.Default. With a lease
// of botcore of 3 seconds, awman's is 0.7 seconds long.
var Rule = lease.Rule{
	Margin: 300 * time.Millisecond, Stopping: 150 * time.Millisecond, Renew: 200 * time.Millisecond, ShortestAwman: 200 * time.Millisecond,
}
