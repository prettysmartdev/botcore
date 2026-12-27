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
		Renew: 2 * time.Second, Expired: 26 * time.Second, Gone: 28 * time.Second,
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
// is renewed at least twice in its length.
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
		case got.Renew <= 0 || got.Renew > got.Awman/2:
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
