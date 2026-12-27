package sqlite

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// crowd is a store where each of the tenants t00, t01, ... has as many ready threads
// of each of the runtimes r0, r1, ...
func crowd(t *testing.T, tenants, runtimes, threads int) *Store {
	t.Helper()
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	for i := range tenants * runtimes * threads {
		ready(t, s, fmt.Sprintf("t%02d", i%tenants), fmt.Sprint("r", i/tenants%runtimes))
	}
	return s
}

// ready makes one more thread that is ready.
func ready(t *testing.T, s *Store, tenant, runtime string) {
	t.Helper()
	th, err := s.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{tenant}, Runtime: runtime})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit(t.Context(), th.ID, store.Submission{}); err != nil {
		t.Fatal(err)
	}
}

// look returns the tenants that a look lists, with their threads.
func look(t *testing.T, s *Store, limit, perTenant int, offers ...store.RuntimeVersion) map[string]int {
	t.Helper()
	w, err := s.Ready(t.Context(), offers, nil, limit, perTenant)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, w := range w {
		seen[w.Tenant]++
	}
	return seen
}

// Looks for one runtime go round without a gap, however many are for another one in
// between, and wherever those end.
func TestReadyGoesRoundForEachRuntime(t *testing.T) {
	const tenants = 10
	s := crowd(t, tenants, 2, 2)
	for range 3 {
		seen := map[string]int{}
		for i := range tenants / 2 {
			for tenant := range look(t, s, 4, 2, store.RuntimeVersion{Name: "r0"}) {
				seen[tenant]++
			}
			for range i {
				look(t, s, 2, 2, store.RuntimeVersion{Name: "r1"})
			}
		}
		if len(seen) != tenants {
			t.Errorf("%d looks list %v; want each of the %d tenants once", tenants/2, seen, tenants)
		}
	}
}

// starts returns where a look for the offers begins.
func (p *places) starts(offers ...store.RuntimeVersion) string {
	from, _ := p.start(offers)
	return from
}

// Looks that repeat in a short cycle, each for some runtimes and with limits of its
// own, come to every tenant that has threads for them. Only some tenants have threads
// of a runtime, so a cycle can stay in step with the ring.
func TestReadyInAnyCycle(t *testing.T) {
	const cases, tenants, runtimes, looks, patience = 4, 6, 3, 30, 10
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	random := rand.New(rand.NewPCG(1, 20)) // one of these cases needs that only places on the way move
	type kind struct {
		offers           []store.RuntimeVersion
		limit, perTenant int
	}
	for c := range cases {
		has := map[pair]bool{}
		for i := range tenants {
			for r := range runtimes {
				if random.IntN(2) == 0 {
					p := pair{fmt.Sprintf("c%d-r%d", c, r), fmt.Sprintf("t%02d", i)}
					ready(t, s, p.Tenant, p.Runtime)
					has[p] = true
				}
			}
		}
		cycle := make([]kind, 2+random.IntN(3))
		for i := range cycle {
			some := 1 + random.IntN(1<<runtimes-1)
			for r := range runtimes {
				if some&(1<<r) != 0 {
					cycle[i].offers = append(cycle[i].offers, store.RuntimeVersion{Name: fmt.Sprintf("c%d-r%d", c, r)})
				}
			}
			cycle[i].limit, cycle[i].perTenant = 1+random.IntN(4), 1+random.IntN(2)
		}
		missed := map[pair]int{} // looks in a row that were for a runtime and didn't come to a tenant with threads of it
		for i := range looks {
			k := cycle[i%len(cycle)]
			seen := look(t, s, k.limit, k.perTenant, k.offers...)
			for p := range has {
				if !slices.Contains(k.offers, store.RuntimeVersion{Name: p.Runtime}) {
					continue
				}
				if missed[p]++; seen[p.Tenant] > 0 {
					missed[p] = 0
				}
				if missed[p] == patience {
					t.Errorf("case %d: %d looks in a row for %s didn't come to %s; the cycle is %v", c, patience, p.Runtime, p.Tenant, cycle)
				}
			}
		}
	}
}

// A runtime gets a place also if its threads lie where no look comes by, because each
// begins after them and is full before the ring ends.
func TestRuntimeOffTheWayGetsAPlace(t *testing.T) {
	s := crowd(t, 12, 1, 1)
	ready(t, s, "t01x", "new")
	r0, other := store.RuntimeVersion{Name: "r0"}, store.RuntimeVersion{Name: "new"}
	for range 10 {
		look(t, s, 6, 1, r0)
		if look(t, s, 6, 1, other, r0)["t01x"] > 0 {
			return
		}
	}
	t.Error("10 looks for a runtime didn't come to its only tenant")
}

// The last tenant of a look gets the room that is left. If that is less than its
// share, the next look begins with it.
func TestReadyGivesWholeShares(t *testing.T) {
	s := crowd(t, 6, 1, 1)
	for range 2 {
		ready(t, s, "t02", "r0")
		ready(t, s, "t05", "r0")
	}
	for range 10 {
		for _, want := range []map[string]int{{"t00": 1, "t01": 1, "t02": 2}, {"t02": 3, "t03": 1}, {"t04": 1, "t05": 3}} {
			if got := look(t, s, 4, 3, store.RuntimeVersion{Name: "r0"}); !maps.Equal(got, want) {
				t.Fatalf("a look lists %v; want %v", got, want)
			}
		}
	}

	// Alone in a look, a tenant can't have more than there is room for.
	s = crowd(t, 2, 1, 3)
	for _, want := range []string{"t00", "t01", "t00"} {
		if got := look(t, s, 2, 3, store.RuntimeVersion{Name: "r0"}); got[want] != 2 {
			t.Errorf("a look lists %v; want two threads of %s", got, want)
		}
	}
}

// A look that ends with a part of the first tenant's share, after the end of the ring,
// hasn't come past the places that lie behind that tenant.
func TestShareCutAfterTheEnd(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	for _, tenant := range []string{"t00", "t00", "t00", "t04", "t05", "t06"} {
		ready(t, s, tenant, "r0")
	}
	ready(t, s, "t02", "r1")
	r0, r1 := store.RuntimeVersion{Name: "r0"}, store.RuntimeVersion{Name: "r1"}
	all := func(store.RuntimeVersion) bool { return true }
	s.places.moved([]store.RuntimeVersion{r0}, all, walk{to: "t03"})
	s.places.moved([]store.RuntimeVersion{r1}, all, walk{to: "t01"})
	if got, want := look(t, s, 4, 3, r0, r1), map[string]int{"t04": 1, "t05": 1, "t06": 1, "t00": 1}; !maps.Equal(got, want) {
		t.Errorf("the look lists %v; want %v", got, want)
	}
	if a, b := s.places.starts(r0), s.places.starts(r1); a != "t06" || b != "t01" {
		t.Errorf("the places are %s and %s; want t06 and t01", a, b)
	}
}

// The threads of a tenant that wait for a pause to be over raise the limits by as many.
// So its others come up beside them, also if one round is as long as one look.
func TestReadyBesidePausedThreads(t *testing.T) {
	const paused, batch, perTenant = 2, 16, 2
	s := crowd(t, 5, 1, paused+perTenant)
	came := 0
	for range 20 {
		if look(t, s, batch+paused, perTenant+paused, store.RuntimeVersion{Name: "r0"})["t04"] > paused {
			came++
		}
	}
	if came < 10 {
		t.Errorf("%d of 20 looks list more of a tenant than its paused threads; want 10 at least", came)
	}
}

// Only the places on the way of a look move.
func TestPlacesOnTheWayMove(t *testing.T) {
	offer := func(name string) store.RuntimeVersion { return store.RuntimeVersion{Name: name} }
	all := func(store.RuntimeVersion) bool { return true }
	for name, tc := range map[string]struct {
		way  walk
		want map[string]string // the offer that was at b, m and y
	}{
		"in the middle":    {walk{from: "b", to: "f"}, map[string]string{"b": "f", "m": "m", "y": "y"}},
		"up to a place":    {walk{from: "c", to: "m"}, map[string]string{"b": "b", "m": "m", "y": "y"}},
		"past the end":     {walk{from: "y", to: "c", wrapped: true}, map[string]string{"b": "c", "m": "m", "y": "c"}},
		"the whole ring":   {walk{from: "b", to: "f", whole: true}, map[string]string{"b": "f", "m": "f", "y": "f"}},
		"round to its own": {walk{from: "m", to: "m", wrapped: true}, map[string]string{"b": "m", "m": "m", "y": "m"}},
	} {
		p := &places{}
		var offers []store.RuntimeVersion
		for _, at := range []string{"b", "m", "y"} {
			offers = append(offers, offer(at))
			p.moved(offers[len(offers)-1:], all, walk{to: at})
		}
		p.moved(offers, all, tc.way)
		for at, want := range tc.want {
			if got := p.starts(offer(at)); got != want {
				t.Errorf("%s: the place at %s is at %s now; want %s", name, at, got, want)
			}
		}
	}
	p := &places{}
	p.moved([]store.RuntimeVersion{offer("a")}, all, walk{to: "x"})
	p.moved([]store.RuntimeVersion{offer("b")}, all, walk{to: "c"})
	if got := p.starts(offer("b"), offer("a")); got != "x" {
		t.Errorf("a look for both begins after %s; want x, which hasn't moved for longer", got)
	}
}

// A look that finds nothing or fails leaves the places as they are, and an offer that
// there is no work for gets none.
func TestLooksThatMoveNoPlace(t *testing.T) {
	s := crowd(t, 6, 1, 1)
	r0, idle, alone := store.RuntimeVersion{Name: "r0"}, store.RuntimeVersion{Name: "idle"}, store.RuntimeVersion{Name: "idle", Tenant: "t01"}
	look(t, s, 2, 1, r0, idle, alone)
	look(t, s, 2, 1, idle)
	look(t, s, 0, 1, r0)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Ready(ended, []store.RuntimeVersion{r0}, nil, 2, 1); err == nil {
		t.Error("a look whose context has ended gave no error")
	}
	for _, o := range []store.RuntimeVersion{r0, {Name: "new"}} {
		if got := s.places.starts(o); got != "t01" {
			t.Errorf("the next look for %s begins after %q; want t01", o.Name, got)
		}
	}
	if len(s.places.all) != 1 || len(s.places.own) != 0 {
		t.Errorf("%v and %v have a place; want r0 only", s.places.all, s.places.own)
	}
}

// A look that takes too long ends with what it has, also if that is nothing, and the
// next one goes on from there. It asks for that one at once, until they have gone round
// the ring.
func TestLookEndsInTime(t *testing.T) {
	const again = "" // the wake without a thread has no tenant
	s := crowd(t, 4, 1, 1)
	var now time.Time
	s.TimeLooks(func() time.Time { now = now.Add(lookFor); return now }) // each ends after one tenant
	looks := func(want ...map[string]int) {
		t.Helper()
		for i, want := range want {
			if got := look(t, s, 10, 1, store.RuntimeVersion{Name: "r0"}); !maps.Equal(got, want) {
				t.Errorf("look %d lists %v; want %v", i, got, want)
			}
		}
	}
	looks(map[string]int{"t00": 1, again: 1}, map[string]int{"t01": 1, again: 1}, map[string]int{"t02": 1, again: 1},
		map[string]int{"t03": 1, again: 1}, map[string]int{"t00": 1})

	// Now nothing can run but the last one's.
	if _, err := s.write.ExecContext(t.Context(), `UPDATE threads SET ready_at = ready_at + 3600000000 WHERE tenant < 't03'`); err != nil {
		t.Fatal(err)
	}
	looks(map[string]int{again: 1}, map[string]int{again: 1}, map[string]int{"t03": 1, again: 1}, map[string]int{})

	// One that ends by itself asks for nothing, and the next that doesn't begins anew.
	looks(map[string]int{again: 1})
	s.TimeLooks(func() time.Time { return now })
	looks(map[string]int{"t03": 1})
	s.TimeLooks(func() time.Time { now = now.Add(lookFor / 2); return now }) // after two tenants
	looks(map[string]int{"t03": 1, again: 1}, map[string]int{})
}

// However many offers come and go, only some places are kept, and also with too few
// of them each tenant gets its turn.
func TestPlacesAreLimited(t *testing.T) {
	const tenants = 8
	s := crowd(t, tenants, 1, 1)
	s.places.most = 4
	seen := map[string]int{}
	for i := range tenants / 2 {
		var offers []store.RuntimeVersion
		for v := range 10 {
			offers = append(offers, store.RuntimeVersion{Name: "r0", Version: fmt.Sprint(i, ".", v)})
		}
		for tenant := range look(t, s, 2, 1, offers...) {
			seen[tenant]++
		}
		if n := len(s.places.all); n > 4 {
			t.Fatalf("%d offers have a place; want 4 at most", n)
		}
	}
	if len(seen) != tenants {
		t.Errorf("%d looks list %v; want %d tenants", tenants/2, seen, tenants)
	}

	all := func(store.RuntimeVersion) bool { return true }
	for _, tenant := range []string{"", "t"} {
		var none places
		for i := range 3 * maxPlaces {
			none.moved([]store.RuntimeVersion{{Name: fmt.Sprint(i), Tenant: tenant}}, all, walk{to: "a"})
		}
		if n := len(none.all) + len(none.own); n > maxPlaces || n < maxPlaces/2 {
			t.Errorf("%d offers have a place; want between %d and %d", n, maxPlaces/2, maxPlaces)
		}
	}

	// Offers to one tenant, however many, take no place from those to all.
	p, r0 := places{most: 4}, store.RuntimeVersion{Name: "r0"}
	p.moved([]store.RuntimeVersion{r0}, all, walk{to: "a"})
	for i := range 100 {
		p.moved([]store.RuntimeVersion{{Name: "r0", Tenant: fmt.Sprint(i)}}, all, walk{to: "b"})
	}
	if got := p.starts(r0); got != "a" {
		t.Errorf("a look for all begins after %s; want a", got)
	}
}

// Two sets of offers, each to tenants of its own, have more offers together than there
// are places. Looks for them in turns come to every tenant of both, and to those of an
// offer to all that is there each time.
func TestMoreOffersThanPlaces(t *testing.T) {
	const tenants = 40
	s := crowd(t, 2*tenants, 1, 1)
	s.places.most = 60
	everyone := store.RuntimeVersion{Name: "all"}
	ready(t, s, "t20x", everyone.Name)
	ready(t, s, "t60x", everyone.Name)
	var sets [2][]store.RuntimeVersion
	for i := range 2 * tenants {
		sets[i/tenants] = append(sets[i/tenants], store.RuntimeVersion{Name: "r0", Tenant: fmt.Sprintf("t%02d", i)})
	}
	seen := map[string]bool{}
	for i := range 200 {
		for tenant := range look(t, s, 4, 1, append(sets[i%2], everyone)...) {
			if seen[tenant] = true; len(seen) == 2*tenants+2 {
				return
			}
		}
		if n := len(s.places.own); n > 60 {
			t.Fatalf("%d offers have a place; want 60 at most", n)
		}
	}
	t.Errorf("200 looks list %d tenants; want %d", len(seen), 2*tenants+2)
}
