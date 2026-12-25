package store

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// listed is a table of threads in memory, by id.
type listed struct {
	threads            []model.ThreadSummary
	walks, reads, most int
}

func (l *listed) list(f ThreadFilter, after ThreadPlace, limit int) (ThreadPage, error) {
	return ListThreads(f, after, limit, func(_ ThreadWalk, after ThreadPlace, n int) (out []WalkedThread, err error) {
		l.walks++
		for _, t := range l.threads {
			if t.ID > after.ID && len(out) < n {
				out = append(out, WalkedThread{ThreadPlace{after.Key, t.ID}, len(f.Under) > 0 && !f.Under.Contains(t.Scope)})
			}
		}
		return out, nil
	}, func(ids []string) (out []model.ThreadSummary, err error) {
		l.reads++
		l.most = max(l.most, len(ids))
		for _, t := range l.threads {
			if slices.Contains(ids, t.ID) {
				out = append(out, t)
			}
		}
		return out, nil
	})
}

// What a page costs doesn't depend on how small it is, also if hardly anything fits.
func TestListReadsAtOnce(t *testing.T) {
	for _, limit := range []int{1, 7, 1000} {
		l := &listed{}
		for i := range 3000 {
			l.threads = append(l.threads, model.ThreadSummary{ID: fmt.Sprintf("%08x-0000-4000-8000-000000000000", i), Runtime: "common", Status: model.ThreadIdle})
		}
		page, err := l.list(ThreadFilter{Runtime: "rare", Status: model.ThreadIdle}, ThreadPlace{}, limit)
		if last := max(limit+1, threadLooks) - 1; err != nil || len(page.Threads) != 0 || page.Next == nil || page.Next.ID != l.threads[last].ID {
			t.Errorf("a page of %d: %+v, %v", limit, page, err)
		}
		if l.walks != 1 || l.reads > 5 {
			t.Errorf("a page of %d took %d and %d queries", limit, l.walks, l.reads)
		}
	}
}

// Threads outside of the scope take part of a page's looks and are not read, and
// where a page ends says no more than the first digits of their ids.
func TestListPassesOutsiders(t *testing.T) {
	l, mine := &listed{}, 0
	outside := map[string]bool{}
	for i := range 5000 {
		s := model.ThreadSummary{ID: fmt.Sprintf("%08x-0000-4000-8000-%012x", rand.Uint32(), i), Status: model.ThreadQueued, Scope: model.Scope{"acme", "eng"}}
		if i%700 != 0 {
			s.Scope = model.Scope{"acme", "sales"}
			outside[s.ID] = true
		} else {
			mine++
		}
		l.threads = append(l.threads, s)
	}
	slices.SortFunc(l.threads, func(a, b model.ThreadSummary) int {
		if a.ID < b.ID {
			return -1
		}
		return 1
	})
	seen := map[string]bool{}
	var after ThreadPlace
	for pages := 1; ; pages++ {
		page, err := l.list(ThreadFilter{Under: model.Scope{"acme", "eng"}, Status: model.ThreadQueued}, after, 50)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range page.Threads {
			if seen[s.ID] || outside[s.ID] {
				t.Errorf("%s is listed, and it was %v or is outside", s.ID, seen[s.ID])
			}
			seen[s.ID] = true
		}
		if page.Next == nil {
			break
		}
		if page.Next.ID <= after.ID || pages > 10 {
			t.Fatalf("page %d goes on after %s, and began after %s", pages, page.Next.ID, after.ID)
		}
		if outside[page.Next.ID] {
			t.Errorf("a page ends at %s, which is outside of the scope", page.Next.ID)
		}
		after = *page.Next
	}
	if len(seen) != mine || l.most > mine {
		t.Errorf("listed %d of %d threads, and read up to %d at once", len(seen), mine, l.most)
	}
}

func TestShort(t *testing.T) {
	const b = "5a3c91d2-1111-4111-8111-111111111111"
	for seen, want := range map[string]string{
		"":                                     "5a3c0000-0000-0000-0000-000000000000",
		"4fffffff-ffff-4fff-8fff-ffffffffffff": "5a3c0000-0000-0000-0000-000000000000",
		"5a3c0000-0000-0000-0000-000000000000": "5a3c91d2-0000-0000-0000-000000000000",
		"5a3c91d2-1111-4111-8111-111111111110": b,
	} {
		if got := short(ThreadPlace{ID: seen}, []WalkedThread{{ThreadPlace{ID: b}, true}}); got.ID != want {
			t.Errorf("after %q it is %s; want %s", seen, got.ID, want)
		}
	}
}
