package tree_test

import (
	"errors"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/tree"
)

func TestCheckSpawn(t *testing.T) {
	limits := model.TreeLimits{Depth: 4, Children: 64, Threads: 256}
	for _, tc := range []struct {
		name                     string
		limits                   model.TreeLimits
		depth, children, threads int
		ok                       bool
	}{
		{"a root alone", limits, 0, 0, 1, true},
		{"onto the last level", limits, 2, 0, 3, true},
		{"below the last level", limits, 3, 0, 4, false},
		{"the last child", limits, 0, 63, 64, true},
		{"one child too many", limits, 0, 64, 65, false},
		{"the last thread", limits, 1, 0, 255, true},
		{"one thread too many", limits, 1, 0, 256, false},
		{"every limit at its edge", limits, 2, 63, 255, true},
		{"no children at all", model.TreeLimits{Depth: 1, Children: 64, Threads: 256}, 0, 0, 1, false},
		{"a limit that was lowered", limits, 5, 80, 300, false},
	} {
		err := tree.CheckSpawn(tc.limits, tc.depth, tc.children, tc.threads)
		if tc.ok && err != nil || !tc.ok && !errors.Is(err, model.ErrLimit) {
			t.Errorf("%s: got %v; want allowed=%v", tc.name, err, tc.ok)
		}
	}
}
