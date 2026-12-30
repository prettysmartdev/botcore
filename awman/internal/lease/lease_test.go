package lease

import (
	"strings"
	"testing"
	"time"
)

// The table of the issue, for botcore's default lease.
func TestDefault(t *testing.T) {
	got, err := For(30 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	want := Times{
		Botcore: 30 * time.Second, Rely: 20 * time.Second, Awman: 6 * time.Second,
		Renew: 2 * time.Second, Answer: 3 * time.Second, Expired: 26 * time.Second, Gone: 28 * time.Second,
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestTooShort(t *testing.T) {
	for _, d := range []time.Duration{0, time.Second, 17 * time.Second, 18*time.Second - 1} {
		_, err := For(d)
		if err == nil || !strings.Contains(err.Error(), Variable) {
			t.Errorf("For(%s) = %v, want an error that names %s", d, err, Variable)
		}
	}
	if Shortest != 18*time.Second {
		t.Errorf("the shortest lease is %s, want 18s", Shortest)
	}
}

// For every lease that is long enough, the times nest: the sandbox is gone
// before botcore's lease ends, awman's lease is one that awman gives, and it
// is renewed at least three times in its length, with time for a second try after one
// that got no answer.
func TestNesting(t *testing.T) {
	for d := Shortest; d <= 10*time.Minute; d += 137 * time.Millisecond {
		got, err := For(d)
		if err != nil {
			t.Fatalf("For(%s): %v", d, err)
		}
		switch {
		case got.Rely > d*2/3:
			t.Fatalf("%s: relies for %s, longer than the SDK does", d, got.Rely)
		case got.Awman < ShortestAwman:
			t.Fatalf("%s: awman's lease is %s", d, got.Awman)
		case got.Renew <= 0 || got.Renew > got.Awman/3 || got.Renew+got.Answer >= got.Awman:
			t.Fatalf("%s: renews every %s a lease of %s", d, got.Renew, got.Awman)
		case got.Expired != got.Rely+got.Awman:
			t.Fatalf("%s: expired at %s", d, got.Expired)
		case got.Gone >= d:
			t.Fatalf("%s: the sandbox is gone at %s", d, got.Gone)
		case d-got.Gone < Margin-Stopping:
			t.Fatalf("%s: only %s are left after the sandbox is gone", d, d-got.Gone)
		}
	}
}

// A test's own rule nests in the same way.
func TestRule(t *testing.T) {
	r := Rule{Margin: 300 * time.Millisecond, Stopping: 100 * time.Millisecond, Renew: 100 * time.Millisecond, ShortestAwman: 200 * time.Millisecond}
	if r.Shortest() != 1500*time.Millisecond {
		t.Errorf("the shortest lease is %s", r.Shortest())
	}
	if _, err := r.For(r.Shortest() - 1); err == nil {
		t.Error("a shorter one is taken")
	}
	got, err := r.For(2 * time.Second)
	if err != nil || got.Gone >= got.Botcore || got.Awman < r.ShortestAwman || got.Renew != r.Renew {
		t.Errorf("got %+v, %v", got, err)
	}
}

// A later owner in botcore is the higher one in awman, however many leases the
// earlier one took.
func TestEpoch(t *testing.T) {
	order := []struct {
		botcore int64
		count   uint64
	}{{0, 1}, {0, MaxCount}, {1, 1}, {1, 2}, {1, MaxCount}, {2, 1}, {maxOwner, 1}, {maxOwner, MaxCount}}
	last := uint64(0)
	for _, o := range order {
		got, err := Epoch(o.botcore, o.count)
		if err != nil {
			t.Fatal(err)
		}
		if got <= last || got > 1<<53-1 {
			t.Errorf("Epoch(%d, %d) = %d after %d", o.botcore, o.count, got, last)
		}
		if b, n := Split(got); b != o.botcore || n != o.count {
			t.Errorf("Split(%d) = %d, %d, want %d, %d", got, b, n, o.botcore, o.count)
		}
		last = got
	}
	for _, bad := range []struct {
		botcore int64
		count   uint64
	}{{-1, 1}, {maxOwner + 1, 1}, {1, 0}, {1, MaxCount + 1}} {
		if got, err := Epoch(bad.botcore, bad.count); err == nil {
			t.Errorf("Epoch(%d, %d) = %d", bad.botcore, bad.count, got)
		}
	}
}
