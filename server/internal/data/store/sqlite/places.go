package sqlite

import (
	"cmp"
	"maps"
	"slices"
	"sync"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// maxPlaces is how many offers have a place at most. What is offered comes from
// the runners, so there is no other limit.
const maxPlaces = 4096

// places says where the looks for ready threads go on. The tenants stand in a ring,
// and each offer has a place in it: every tenant up to there had its turn in a look
// for that offer. With one place for all of them, looks for other offers, such as
// while the runners of one runtime are full, would move it past tenants that got
// nothing.
type places struct {
	most int // offers, if not maxPlaces

	mu    sync.Mutex
	of    map[store.RuntimeVersion]place
	looks uint64 // that listed something
	last  string // where the last one ended
}

type place struct {
	tenant string
	look   uint64 // the one that moved it here
}

// start is the tenant after which a look for these offers begins: the place that
// hasn't moved for the longest time. So none is left behind, whatever else is
// offered with it. Offers that are looked for together soon share a place, and then
// each tenant comes up once in a round.
func (p *places) start(offers []store.RuntimeVersion) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	from, oldest := p.last, p.looks+1
	for _, o := range offers {
		if at, ok := p.of[o]; ok && at.look < oldest {
			from, oldest = at.tenant, at.look
		}
	}
	return from
}

// walk is the part of the ring that a look has gone through.
type walk struct {
	from, to string // after the one, up to the other
	wrapped  bool   // past the end of the ring
	whole    bool   // all of it
}

func (w walk) covers(tenant string) bool {
	if w.wrapped {
		return w.whole || tenant >= w.from || tenant <= w.to
	}
	return w.whole || tenant >= w.from && tenant <= w.to
}

// moved notes a look for these offers that listed something. An offer whose place
// lies on the way moves to the end of it. Any other stays, because the tenants
// between its place and the way had no turn. One without a place gets one only if
// there is something for it.
func (p *places) moved(offers []store.RuntimeVersion, busy func(store.RuntimeVersion) bool, w walk) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.looks++
	p.last = w.to
	if p.of == nil {
		p.of = map[store.RuntimeVersion]place{}
	}
	for _, o := range offers {
		// Another look may have moved it meanwhile, so this doesn't rely on start.
		if at, ok := p.of[o]; ok && w.covers(at.tenant) || !ok && busy(o) {
			p.of[o] = place{w.to, p.looks}
		}
	}
	most := cmp.Or(p.most, maxPlaces)
	if len(p.of) <= most {
		return
	}
	// Those whose places haven't moved for the longest time go. If they come back, they
	// begin with the others. Half of them go, so that this is seldom.
	oldest := slices.SortedFunc(maps.Keys(p.of), func(a, b store.RuntimeVersion) int { return cmp.Compare(p.of[a].look, p.of[b].look) })
	for _, o := range oldest[:len(oldest)-most/2] {
		delete(p.of, o)
	}
}
