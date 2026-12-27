package sqlite

import (
	"cmp"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// maxPlaces is how many offers have a place at most, once for those to all tenants
// and once for those to one. What is offered comes from the runners, so there is no
// other limit.
const maxPlaces = 4096

// places says where the looks for ready threads go on. The tenants stand in a ring,
// and each offer that there is work for has a place in it: every tenant up to there
// had its turn in a look for that offer. With one place for all of them, looks for
// other offers, such as while the runners of one runtime are full, would move it past
// tenants that got nothing.
type places struct {
	most int // offers of each kind, if not maxPlaces

	mu    sync.Mutex
	all   map[store.RuntimeVersion]place // offers to all tenants
	own   map[store.RuntimeVersion]place // offers to one
	looks uint64                         // that moved a place
	last  string                         // where the last one ended

	late  bool   // the last look ended by its time
	first string // where the first of those in a row began
}

type place struct {
	tenant string
	look   uint64 // the one that moved it here
}

// of returns the places of the offers of one kind.
func (p *places) of(o store.RuntimeVersion) map[store.RuntimeVersion]place {
	if p.all == nil {
		p.all, p.own = map[store.RuntimeVersion]place{}, map[store.RuntimeVersion]place{}
	}
	if o.Tenant == "" {
		return p.all
	}
	return p.own
}

// start is the tenant after which a look for these offers begins: the place that
// hasn't moved for the longest time. That look moves it, so of the offers that have a
// place none is left behind. Those without one count for nothing here, and get one
// with the look if there is work for them. Offers that are looked for together soon
// share a place, and then each tenant comes up once in a round.
//
// unplaced are the runtimes whose offers to all have no place, or not each.
func (p *places) start(offers []store.RuntimeVersion) (from string, unplaced map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	from, unplaced = p.last, map[string]bool{}
	oldest := p.looks + 1
	for _, o := range offers {
		at, ok := p.of(o)[o]
		if ok && at.look < oldest {
			from, oldest = at.tenant, at.look
		}
		if !ok && o.Tenant == "" {
			unplaced[o.Name] = true
		}
	}
	return from, unplaced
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

// moved notes how far a look for these offers has come. An offer whose place lies on
// the way moves to the end of it. Any other stays, because the tenants between its
// place and the way had no turn. One without a place gets one only if there is work
// for it.
func (p *places) moved(offers []store.RuntimeVersion, busy func(store.RuntimeVersion) bool, w walk) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.looks++
	p.last = w.to
	for _, o := range offers {
		// Another look may have moved it meanwhile, so this doesn't rely on start.
		of := p.of(o)
		if at, ok := of[o]; ok && w.covers(at.tenant) || !ok && busy(o) {
			of[o] = place{w.to, p.looks}
		}
	}
	forget(p.all, cmp.Or(p.most, maxPlaces))
	forget(p.own, cmp.Or(p.most, maxPlaces))
}

// goesOn reports whether the next look has to follow at once: this one ended by its
// time, and those in a row that did haven't gone round the ring yet. After a round,
// what can't run would only be gone through again.
func (p *places) goesOn(w walk, late bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case !late:
		p.late = false
	case !p.late:
		p.late, p.first = true, w.from
	case w.covers(p.first):
		p.late = false
	}
	return p.late
}

// forget drops half of the places if there are too many, so that this is seldom. It
// takes any of them. A runner brings many offers at once, which share a place, and it
// is kept as long as one of them is. If the oldest went, runners that are looked for in
// turns could take each other's places all the time.
func forget(of map[store.RuntimeVersion]place, most int) {
	if len(of) <= most {
		return
	}
	offers := slices.Collect(maps.Keys(of))
	rand.Shuffle(len(offers), func(i, j int) { offers[i], offers[j] = offers[j], offers[i] })
	for _, o := range offers[most/2:] {
		delete(of, o)
	}
}
