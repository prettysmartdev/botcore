// Package tree holds the rules for threads in trees. It reads and writes nothing:
// the engine and the stores tell it what they have read, and do what it says.
package tree

import (
	"encoding/json"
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

// EndCancelsChildren says whether the end of a turn cancels the children that it
// spawned. was is its status before the end. A turn that can't park can't wait for
// its children, so its regular end is no reason to stop them. They report with a
// new turn.
func EndCancelsChildren(was, end model.TurnStatus, canPark bool) bool {
	return was != model.TurnQueued && (end != model.TurnDone || canPark)
}

// Parent is what a store reads about a child's parent. It has both locked, so
// this holds until the commit.
type Parent struct {
	Thread   string // empty for a root
	CanPark  bool   // whether the turn that spawned the child can park
	Parked   bool   // whether the parent has a parked turn now
	Orphaned bool   // whether the child was cancelled along with its parent
}

// News is what a parent gets. A store does it in the order of the fields, and a
// report goes behind what is queued.
type News struct {
	Resume bool    // make the parent ready, and have its parked turn go on
	Signal bool    // store child_done for the turn that spawned the child
	Report *Report // queue this input, unless its key was used
}

// Report is the input that brings a child's result to a parent that can't park.
type Report struct {
	Key   string
	Input []model.Message
}

// Ended says what the parent gets when the child's turn number turnN has ended
// with the result r.
func Ended(p Parent, turnN int64, r model.ChildResult) (News, error) {
	// The spawn gave the child its first turn. Others are not its result.
	return news(p, true, turnN == 1, r)
}

// Deleted says what the parent gets when the child is deleted. unfinished says
// that the child's first turn had not ended, so the parent has no result yet.
func Deleted(p Parent, child string, unfinished bool) (News, error) {
	return news(p, false, unfinished, DeletedResult(child))
}

func news(p Parent, signal, owed bool, r model.ChildResult) (News, error) {
	switch {
	case p.Thread == "":
		return News{}, nil
	case p.CanPark:
		return News{Resume: true, Signal: signal}, nil
	}
	// The child reports with a turn of its own. But a parked turn may join it,
	// whatever turn spawned it, and even if it is orphaned.
	n := News{Resume: p.Parked}
	if !owed || p.Orphaned {
		return n, nil
	}
	text, err := json.Marshal(r)
	if err != nil {
		return News{}, err
	}
	n.Report = &Report{Key: model.ChildKeyPrefix + r.ThreadID,
		Input: []model.Message{{Role: model.RoleChild, Text: string(text)}}}
	return n, nil
}

// DeletedResult is the result of a child that was deleted.
func DeletedResult(child string) model.ChildResult {
	return model.ChildResult{ThreadID: child, Status: model.TurnCancelled, Error: "the thread was deleted"}
}
