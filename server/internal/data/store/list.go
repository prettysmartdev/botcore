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
// an index. The scope is always checked by the query of the walk, so a place
// never names a thread outside of it. ListThreads checks all else on what the walk
// finds.
type ThreadWalk int

const (
	// WalkIDs is by id, within the range of the prefix: the primary key.
	WalkIDs ThreadWalk = iota
	// WalkTurns is by tenant and id, over the unfinished turns of one status:
	// turns_status, or turns_tenant on SQLite. A thread is found once for each of
	// them.
	WalkTurns
	// WalkScope is by scope and id: threads_scope.
	WalkScope
	// WalkRuntime is by id, within one runtime: threads_runtime.
	WalkRuntime
)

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
	return f.Status == "" && (f.Runtime == "" || w == WalkRuntime) && (f.IDPrefix == "" || w == WalkIDs)
}

func (f ThreadFilter) fits(s model.ThreadSummary) bool {
	return (len(f.Under) == 0 || f.Under.Contains(s.Scope)) && (f.Runtime == "" || f.Runtime == s.Runtime) &&
		(f.Status == "" || f.Status == s.Status) && strings.HasPrefix(s.ID, strings.ToLower(f.IDPrefix))
}

// IDRange returns the first and the last id that could begin with the prefix. False
// if none can.
func (f ThreadFilter) IDRange() (from, to string, ok bool) {
	const lowest, highest = "00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"
	p := strings.ToLower(f.IDPrefix)
	if len(p) > len(lowest) {
		return "", "", false
	}
	from, to = p+lowest[len(p):], p+highest[len(p):]
	return from, to, model.IsID(from)
}

// threadLooks is how many places a page looks at if some may not fit. So a page
// takes a bounded time, and can end with fewer threads than there is room for.
const threadLooks = 1000

// ListThreads makes a page of a list. walk returns up to n places after the given
// one, in order, and read the summaries of the threads that are still there.
func ListThreads(f ThreadFilter, after ThreadPlace, limit int,
	walk func(w ThreadWalk, after ThreadPlace, n int) ([]ThreadPlace, error),
	read func(ids []string) ([]model.ThreadSummary, error),
) (page ThreadPage, err error) {
	if _, _, ok := f.IDRange(); !ok || limit < 1 {
		return page, nil
	}
	w, looks := f.Walk(), limit+1
	if !f.exact(w) {
		looks = max(looks, threadLooks)
	}
	places, err := walk(w, after, looks)
	if err != nil {
		return page, err
	}
	more := len(places) == looks
	// A thread with several turns is there several times in a row.
	places = slices.Compact(places)
	for len(places) > 0 {
		some := places[:min(limit, len(places))]
		ids := make([]string, len(some))
		for i, p := range some {
			ids[i] = p.ID
		}
		found, err := read(ids)
		if err != nil {
			return ThreadPage{}, err
		}
		byID := make(map[string]model.ThreadSummary, len(found))
		for _, s := range found {
			byID[s.ID] = s
		}
		for i, p := range some {
			if s, ok := byID[p.ID]; ok && f.fits(s) {
				page.Threads = append(page.Threads, s)
			}
			if rest := len(places) - i - 1; len(page.Threads) == limit && (rest > 0 || more) {
				page.Next = &p
				return page, nil
			}
		}
		if places = places[len(some):]; len(places) == 0 && more {
			page.Next = &some[len(some)-1]
		}
	}
	return page, nil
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
