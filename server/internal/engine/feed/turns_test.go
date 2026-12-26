package feed

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
)

// Places go to the tenants in turn, up to each one's most, and none is lost.
func TestTurns(t *testing.T) {
	ts := newTurns(3, 2)
	got := make(chan string, 100)
	want := func(names ...string) {
		t.Helper()
		var have []string
		for range names {
			have = append(have, await.Get(t, fmt.Sprintf("the next of %q after %q", names, have), got))
		}
		if slices.Sort(have); !slices.Equal(have, names) || len(got) > 0 {
			t.Fatalf("%q got places, and %d more; want %q", have, len(got), names)
		}
	}
	waits := func(tenant string, n int) {
		t.Helper()
		await.Until(t, fmt.Sprintf("%d of %s to wait", n, tenant), func() bool {
			ts.mu.Lock()
			defer ts.mu.Unlock()
			return len(ts.waiting[tenant]) == n
		})
	}
	join := func(ctx context.Context, tenant string, n int) {
		for range n {
			go func() {
				if err := ts.take(ctx, tenant); err == nil {
					got <- tenant
				} else if !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
		}
	}
	join(t.Context(), "a", 5)
	want("a", "a") // the third place is for others
	waits("a", 3)
	join(t.Context(), "b", 1)
	want("b")
	left, leave := context.WithCancel(t.Context())
	join(left, "d", 1)
	waits("d", 1)
	join(t.Context(), "c", 2)
	waits("c", 2)
	leave()
	waits("d", 0)
	ts.give("a") // a came first, then c
	want("a")
	ts.give("a")
	want("c")
	ts.give("b")
	want("a")
	ts.give("c")
	want("c")
	for _, tenant := range []string{"a", "a", "c"} {
		ts.give(tenant)
	}
	want("a")
	ts.give("a")
	if ts.free != 3 || len(ts.running)+len(ts.waiting)+len(ts.order) != 0 {
		t.Errorf("at the end: %+v", ts)
	}
}
