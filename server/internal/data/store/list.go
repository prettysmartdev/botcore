package store

import (
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// ThreadFilter says which threads to list: those that fit all that is set.
type ThreadFilter struct {
	Under    model.Scope
	Runtime  string
	Status   model.ThreadStatus
	IDPrefix string
}

// ThreadPlace is where a list of threads goes on. The zero value is the start.
type ThreadPlace struct {
	Key string // what the walk is ordered by before the id, if anything
	ID  string
}

// ThreadPage is a part of a list of threads.
type ThreadPage struct {
	Threads []model.ThreadSummary
	// Next is where the list goes on. Nil at its end.
	Next *ThreadPlace
}

// ThreadWalk is the order in which a list goes through the threads. Each one has
// an index. The query of the walk says which threads are in the scope, so that no
// others are read. ListThreads checks all else on what the walk finds.
type ThreadWalk int

const (
	// WalkIDs is by id, within the range of the prefix: the primary key.
	WalkIDs ThreadWalk = iota
	// WalkTurns is by tenant and id, over the unfinished turns of one status:
	// turns_status, or turns_tenant on SQLite. A thread can be found once for each of
	// them. Where some may be outside of the scope it is found once: see short.
	WalkTurns
	// WalkScope is by scope and id: threads_scope.
	WalkScope
	// WalkRuntime is by id, within one runtime: threads_runtime.
	WalkRuntime
)

// WalkedThread is a thread that a walk came by.
type WalkedThread struct {
	ThreadPlace
	// Outside says that it is not in the filter's scope. The walk counts it, because
	// it had to look at it.
	Outside bool
}

// Walk picks the walk that finds the fewest threads that don't fit.
func (f ThreadFilter) Walk() ThreadWalk {
	active := f.Status != "" && f.Status != model.ThreadIdle
	switch {
	// Among ids, which are random, four digits leave one thread in 65536.
	case len(f.IDPrefix) >= 4 || f.IDPrefix != "" && len(f.Under) == 0:
		return WalkIDs
	case active:
		return WalkTurns
	case len(f.Under) > 0:
		return WalkScope
	case f.Runtime != "":
		return WalkRuntime
	}
	return WalkIDs
}

// exact reports whether all that the walk finds fits.
func (f ThreadFilter) exact(w ThreadWalk) bool {
	return f.Status == "" && (len(f.Under) == 0 || w == WalkScope) && (f.Runtime == "" || w == WalkRuntime) && (f.IDPrefix == "" || w == WalkIDs)
}

func (f ThreadFilter) fits(s model.ThreadSummary) bool {
	return (len(f.Under) == 0 || f.Under.Contains(s.Scope)) && (f.Runtime == "" || f.Runtime == s.Runtime) &&
		(f.Status == "" || f.Status == s.Status) && strings.HasPrefix(s.ID, strings.ToLower(f.IDPrefix))
}

// LowestID comes before every id of a thread.
const LowestID = "00000000-0000-0000-0000-000000000000"

// IDRange returns the first and the last id that could begin with the prefix. False
// if none can.
func (f ThreadFilter) IDRange() (from, to string, ok bool) {
	const highest = "ffffffff-ffff-ffff-ffff-ffffffffffff"
	p := strings.ToLower(f.IDPrefix)
	if len(p) > len(LowestID) {
		return "", "", false
	}
	from, to = p+LowestID[len(p):], p+highest[len(p):]
	return from, to, model.IsID(from)
}

// threadLooks is how many places a page looks at if some may not fit. So a page
// takes a bounded time, and can end with fewer threads than there is room for.
const threadLooks = 1000

// threadReads is how many threads one query reads. It doesn't depend on the size of
// the page: a small page can look at as many threads as a large one.
const threadReads = 250

// ListThreads makes a page of a list. walk returns the n threads that come after
// a place in its order, or all if there are fewer, and read the summaries of the threads that are still there.
func ListThreads(f ThreadFilter, after ThreadPlace, limit int,
	walk func(w ThreadWalk, after ThreadPlace, n int) ([]WalkedThread, error),
	read func(ids []string) ([]model.ThreadSummary, error),
) (page ThreadPage, err error) {
	if _, _, ok := f.IDRange(); !ok || limit < 1 {
		return page, nil
	}
	w, looks := f.Walk(), limit+1
	if !f.exact(w) {
		looks = max(looks, threadLooks)
	}
	walked, err := walk(w, after, looks)
	if err != nil {
		return page, err
	}
	if len(walked) == looks {
		last := walked[looks-1]
		if last.Outside {
			last.ThreadPlace = short(after, walked)
		}
		page.Next = &last.ThreadPlace
	}
	// A thread with several turns is there several times in a row.
	walked = slices.Compact(walked)
	inside := slices.DeleteFunc(walked, func(t WalkedThread) bool { return t.Outside })
	for len(inside) > 0 {
		some := inside[:min(threadReads, len(inside))]
		inside = inside[len(some):]
		ids := make([]string, len(some))
		for i, t := range some {
			ids[i] = t.ID
		}
		found, err := read(ids)
		if err != nil {
			return ThreadPage{}, err
		}
		byID := make(map[string]model.ThreadSummary, len(found))
		for _, s := range found {
			byID[s.ID] = s
		}
		for i, t := range some {
			if s, ok := byID[t.ID]; ok && f.fits(s) {
				page.Threads = append(page.Threads, s)
			}
			if len(page.Threads) == limit {
				if page.Next != nil || i < len(some)-1 || len(inside) > 0 {
					page.Next = &t.ThreadPlace
				}
				return page, nil
			}
		}
	}
	return page, nil
}

// short is the place to go on from if the walk ended at a thread outside of the
// scope. The caller gets the place and must not learn that thread's id. So it is an
// id before that, of which only the first digits are right, and after all that the
// caller has seen. What lies between is outside, and the next page looks at it
// again. A walk finds each such thread once and 1000 threads at most, so two pages
// don't end at the same one, and its id is random. So a list tells no more than
// those digits of it.
func short(after ThreadPlace, walked []WalkedThread) ThreadPlace {
	last, seen := walked[len(walked)-1].ThreadPlace, ""
	if after.Key == last.Key {
		seen = after.ID
	}
	for _, t := range walked {
		if !t.Outside {
			seen = t.ID
		}
	}
	n := 0
	for n < len(seen) && seen[n] == last.ID[n] {
		n++
	}
	// One more digit is enough to be after what was seen. Three more leave little to
	// look at again.
	n = min(n+4, len(last.ID))
	return ThreadPlace{Key: last.Key, ID: last.ID[:n] + LowestID[n:]}
}

// RunnerGone is after how long without a refresh a runner is no longer listed.
// Its instance has died or can't reach the database.
const RunnerGone = 30 * time.Second

// RunnerSeen is a runner that is connected now.
type RunnerSeen struct {
	model.ConnectedRunner
	For time.Duration // how long it has been connected
}

// RunnerConn names one connection of a runner.
type RunnerConn struct{ Owner, Conn string }
