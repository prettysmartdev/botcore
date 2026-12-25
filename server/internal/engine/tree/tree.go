// Package tree holds the rules for threads in trees.
package tree

import (
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// CheckSpawn says whether a thread at the given depth, with that many unfinished
// children, in a tree of that many unfinished threads, may spawn one more child.
// Those that have finished don't count, so a thread can go on spawning for as long
// as it lives.
func CheckSpawn(l model.TreeLimits, depth, liveChildren, liveThreads int) error {
	switch {
	case depth+2 > l.Depth:
		return fmt.Errorf("%w: a tree has at most %d levels and this thread is on level %d",
			model.ErrLimit, l.Depth, depth+1)
	case liveChildren >= l.Children:
		return fmt.Errorf("%w: a thread has at most %d unfinished children", model.ErrLimit, l.Children)
	case liveThreads >= l.Threads:
		return fmt.Errorf("%w: a tree has at most %d unfinished threads", model.ErrLimit, l.Threads)
	}
	return nil
}
