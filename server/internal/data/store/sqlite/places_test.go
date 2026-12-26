package sqlite

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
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

// Whatever sets of offers the looks are for, none is forgotten: the looks that one is
// part of come to every tenant, within as many rounds as there are offers.
func TestReadyWithAnySetsOfOffers(t *testing.T) {
	const tenants, runtimes, perLook = 8, 4, 2
	const rounds = runtimes * (tenants/perLook + 1)
	s := crowd(t, tenants, runtimes, 1)
	random := rand.New(rand.NewPCG(1, 2))
	since := map[string]int{} // looks for a runtime since a tenant came up in one
	for range 400 {
		var offers []store.RuntimeVersion
		for i := range runtimes {
			if random.IntN(runtimes) <= i/2 { // some are there more often
				offers = append(offers, store.RuntimeVersion{Name: fmt.Sprint("r", i)})
			}
		}
		if len(offers) == 0 {
			continue
		}
		seen := look(t, s, perLook*len(offers), len(offers), offers...)
		for _, o := range offers {
			for i := range tenants {
				tenant := fmt.Sprintf("t%02d", i)
				key := o.Name + " " + tenant
				if since[key]++; seen[tenant] > 0 {
					since[key] = 0
				}
				if since[key] > rounds {
					t.Fatalf("%d looks for %s didn't come to %s", since[key], o.Name, tenant)
				}
			}
		}
	}
}

// A look that has room for a part of a tenant's threads takes that part. It drops
// no other tenant for them, whose turn would be over then.
func TestReadyPassesNobodyOver(t *testing.T) {
	s := crowd(t, 6, 1, 1)
	for range 2 {
		ready(t, s, "t02", "r0")
		ready(t, s, "t05", "r0")
	}
	for range 20 {
		for _, want := range []map[string]int{{"t00": 1, "t01": 1, "t02": 2}, {"t03": 1, "t04": 1, "t05": 2}} {
			if got := look(t, s, 4, 3, store.RuntimeVersion{Name: "r0"}); !maps.Equal(got, want) {
				t.Fatalf("a look lists %v; want %v", got, want)
			}
		}
	}
}

// A look that finds nothing or fails leaves the places as they are.
func TestLooksThatMoveNoPlace(t *testing.T) {
	s := crowd(t, 6, 1, 1)
	r0 := store.RuntimeVersion{Name: "r0"}
	look(t, s, 2, 1, r0)
	want := s.places.start([]store.RuntimeVersion{r0})
	look(t, s, 2, 1, store.RuntimeVersion{Name: "nothing"})
	look(t, s, 0, 1, r0)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Ready(ended, []store.RuntimeVersion{r0}, nil, 2, 1); err == nil {
		t.Error("a look whose context has ended gave no error")
	}
	for _, o := range []store.RuntimeVersion{r0, {Name: "new"}} {
		if got := s.places.start([]store.RuntimeVersion{o}); got != want || want != "t01" {
			t.Errorf("the next look for %s begins after %q; it was %q, and want t01", o.Name, got, want)
		}
	}
	if len(s.places.of) != 1 {
		t.Errorf("%v have a place; want r0 only", s.places.of)
	}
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
		if n := len(s.places.of); n > 4 {
			t.Fatalf("%d offers have a place; want 4 at most", n)
		}
	}
	if len(seen) != tenants {
		t.Errorf("%d looks list %v; want %d tenants", tenants/2, seen, tenants)
	}

	// Those that were looked for last are kept.
	p := &places{most: 4}
	all := func(store.RuntimeVersion) bool { return true }
	for i := range 100 {
		p.moved([]store.RuntimeVersion{{Name: "often"}, {Name: fmt.Sprint(i)}}, all, walk{to: "a", whole: true})
	}
	if _, ok := p.of[store.RuntimeVersion{Name: "often"}]; !ok || len(p.of) > 4 {
		t.Errorf("%v have a place; want the one that is always there, and 4 at most", p.of)
	}
	var none places
	for i := range 3 * maxPlaces {
		none.moved([]store.RuntimeVersion{{Name: fmt.Sprint(i)}}, all, walk{to: "a"})
	}
	if n := len(none.of); n > maxPlaces || n < maxPlaces/2 {
		t.Errorf("%d offers have a place; want between %d and %d", n, maxPlaces/2, maxPlaces)
	}
}
