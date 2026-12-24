// Package tree holds the rules for threads in trees.
package tree

import (
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// CheckSpawn says whether a thread at the given depth, with that many
// children, in a tree of that many threads, may spawn one more child.
func CheckSpawn(l model.TreeLimits, depth, children, threads int) error {
	switch {
	case depth+2 > l.Depth:
		return fmt.Errorf("%w: a tree has at most %d levels and this thread is on level %d",
			model.ErrLimit, l.Depth, depth+1)
	case children >= l.Children:
		return fmt.Errorf("%w: a thread has at most %d children", model.ErrLimit, l.Children)
	case threads >= l.Threads:
		return fmt.Errorf("%w: a tree has at most %d threads", model.ErrLimit, l.Threads)
	}
	return nil
}
