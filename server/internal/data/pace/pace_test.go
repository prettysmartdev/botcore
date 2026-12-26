package pace

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

var errLook = errors.New("no luck")

// looks runs p and returns when each look began, counted from the start. look gets
// the number of the call, from 1.
func looks(t *testing.T, p Poller, until time.Duration, look func(ctx context.Context, n int) (bool, error)) []time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), until)
	defer cancel()
	began := time.Now()
	var at []time.Duration
	p.Run(ctx, func(ctx context.Context) (bool, error) {
		at = append(at, time.Since(began))
		return look(ctx, len(at))
	})
	if ctx.Err() == nil {
		t.Error("Run returned before ctx ended")
	}
	return at
}

func wantLooks(t *testing.T, got []time.Duration, want ...time.Duration) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("looks at %v, want %v", got, want)
	}
}

func idle(context.Context, int) (bool, error) { return false, nil }

func TestPollerLooksAtOnceAndAtEveryTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := looks(t, Poller{Every: 10 * time.Second}, 35*time.Second, idle)
		wantLooks(t, got, 0, 10*time.Second, 20*time.Second, 30*time.Second)
	})
}

func TestPollerWithoutTicksLooksWhenPoked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNudge()
		time.AfterFunc(7*time.Second, n.Poke)
		wantLooks(t, looks(t, Poller{Nudge: n}, time.Hour, idle), 0, 7*time.Second)
	})
	synctest.Test(t, func(t *testing.T) {
		wantLooks(t, looks(t, Poller{}, time.Hour, idle), 0)
	})
}

func TestPollerPokeDoesNotMoveTheTicks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNudge()
		time.AfterFunc(7*time.Second, n.Poke)
		got := looks(t, Poller{Every: 10 * time.Second, Nudge: n}, 25*time.Second, idle)
		wantLooks(t, got, 0, 7*time.Second, 10*time.Second, 20*time.Second)
	})
}

func TestPollerPokesDuringALookCauseOneMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNudge()
		got := looks(t, Poller{Nudge: n}, time.Hour, func(_ context.Context, call int) (bool, error) {
			if call == 1 {
				for range 3 {
					time.Sleep(time.Second)
					n.Poke()
				}
				time.Sleep(time.Second)
			}
			return false, nil
		})
		wantLooks(t, got, 0, 4*time.Second)
	})
}

func TestPollerTicksDuringALookCauseOneMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := looks(t, Poller{Every: 10 * time.Second}, 55*time.Second, func(_ context.Context, call int) (bool, error) {
			if call == 1 {
				time.Sleep(34 * time.Second) // three ticks
			}
			return false, nil
		})
		wantLooks(t, got, 0, 34*time.Second, 40*time.Second, 50*time.Second)
	})
}

func TestPollerGoesOnWhileThereIsMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := looks(t, Poller{Every: 10 * time.Second}, 15*time.Second, func(_ context.Context, call int) (bool, error) {
			time.Sleep(time.Second)
			return call < 3, nil
		})
		wantLooks(t, got, 0, time.Second, 2*time.Second, 10*time.Second)
	})
}

func TestPollerEnds(t *testing.T) {
	// Each ends Run at 5 seconds, when it is somewhere else.
	tests := map[string]struct {
		p     Poller
		look  func(context.Context, int) (bool, error)
		looks int
	}{
		"during a look": {Poller{Every: time.Second}, func(ctx context.Context, _ int) (bool, error) {
			<-ctx.Done()
			return true, nil // and still there is no other
		}, 1},
		"during a wait":           {Poller{Every: time.Hour}, idle, 1},
		"during a wait for pokes": {Poller{Nudge: NewNudge()}, idle, 1},
		"after a failure": {Poller{Every: time.Second, Backoff: Backoff{First: time.Hour}},
			func(context.Context, int) (bool, error) { return false, errLook }, 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if tt.p.Nudge.c != nil {
					tt.p.Nudge = NewNudge() // one of this bubble
				}
				began := time.Now()
				got := looks(t, tt.p, 5*time.Second, tt.look)
				if len(got) != tt.looks {
					t.Errorf("%d looks, want %d", len(got), tt.looks)
				}
				if took := time.Since(began); took != 5*time.Second {
					t.Errorf("Run took %v, want 5s", took)
				}
			})
		})
	}
	t.Run("before the first look", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		Poller{Every: time.Second}.Run(ctx, func(context.Context) (bool, error) {
			t.Error("a look after the end")
			return false, nil
		})
	})
}

func TestPollerWaitsLongerAfterEachFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNudge()
		p := Poller{Every: 10 * time.Second, Nudge: n, Backoff: Backoff{First: time.Second, Most: 4 * time.Second}}
		got := looks(t, p, 40*time.Second, func(_ context.Context, call int) (bool, error) {
			switch {
			case call <= 5:
				time.AfterFunc(500*time.Millisecond, n.Poke) // which makes no wait shorter
				return true, errLook                         // and there is no more
			case call == 7:
				return false, errLook // the first one again
			}
			return false, nil
		})
		wantLooks(t, got, 0, time.Second, 3*time.Second, 7*time.Second, 11*time.Second, 15*time.Second, // failures until here
			25*time.Second, 26*time.Second, 36*time.Second)
	})
}

func TestPollerWithoutBackoffWaitsAsUsualAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNudge()
		time.AfterFunc(3*time.Second, n.Poke)
		got := looks(t, Poller{Every: 10 * time.Second, Nudge: n}, 15*time.Second,
			func(context.Context, int) (bool, error) { return true, errLook })
		wantLooks(t, got, 0, 3*time.Second, 10*time.Second)
	})
}

func TestBackoffAfter(t *testing.T) {
	tests := []struct {
		b        Backoff
		failures int
		want     time.Duration
	}{
		{Backoff{First: time.Second, Most: time.Minute}, -1, 0},
		{Backoff{First: time.Second, Most: time.Minute}, 0, 0},
		{Backoff{First: time.Second, Most: time.Minute}, 1, time.Second},
		{Backoff{First: time.Second, Most: time.Minute}, 2, 2 * time.Second},
		{Backoff{First: time.Second, Most: time.Minute}, 6, 32 * time.Second},
		{Backoff{First: time.Second, Most: time.Minute}, 7, time.Minute},
		{Backoff{First: time.Second, Most: time.Minute}, math.MaxInt, time.Minute},
		{Backoff{First: time.Second, Most: math.MaxInt64}, math.MaxInt, math.MaxInt64},
		{Backoff{First: math.MaxInt64, Most: math.MaxInt64}, math.MaxInt, math.MaxInt64},
		{Backoff{First: time.Second}, 1, time.Second},
		{Backoff{First: time.Second}, math.MaxInt, time.Second},
		{Backoff{}, 3, 0},
	}
	for _, tt := range tests {
		if got := tt.b.After(tt.failures); got != tt.want {
			t.Errorf("%+v.After(%d) = %v, want %v", tt.b, tt.failures, got, tt.want)
		}
	}
}

func TestBackoffJitter(t *testing.T) {
	for _, first := range []time.Duration{1, 2, 3, time.Second, math.MaxInt64} {
		b := Backoff{First: first, Jitter: true}
		seen := map[time.Duration]bool{}
		for range 200 {
			d := b.After(1)
			if d < first/2 || d > first {
				t.Fatalf("a wait of %v for First = %v", d, first)
			}
			seen[d] = true
		}
		if first >= time.Second && len(seen) < 100 {
			t.Errorf("only %d different waits of 200 for First = %v", len(seen), first)
		}
	}
}

func TestSleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		began := time.Now()
		if !Sleep(ctx, 3*time.Second) || time.Since(began) != 3*time.Second {
			t.Errorf("Sleep ended early, after %v", time.Since(began))
		}
		if !Sleep(ctx, 0) || !Sleep(ctx, -time.Second) {
			t.Error("no wait counts as one that ctx ended")
		}
		if Sleep(ctx, time.Hour) || time.Since(began) != 5*time.Second {
			t.Errorf("Sleep didn't end with ctx, but after %v", time.Since(began))
		}
		if Sleep(ctx, 0) {
			t.Error("no wait counts as slept although ctx had ended")
		}
	})
}

func TestNudgeKeepsOnePoke(t *testing.T) {
	n := NewNudge()
	for range 3 {
		n.Poke()
	}
	<-n.C()
	select {
	case <-n.C():
		t.Error("three pokes were more than one")
	default:
	}
	Nudge{}.Poke() // does nothing
}

func TestPlaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPlaces(2)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		// A free place needs no waiting, so it doesn't matter that ctx has ended.
		for range 2 {
			if err := p.Take(ended); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Take(ended); !errors.Is(err, context.Canceled) {
			t.Errorf("a third of two places: %v", err)
		}
		time.AfterFunc(time.Second, p.Give)
		began := time.Now()
		if err := p.Take(t.Context()); err != nil || time.Since(began) != time.Second {
			t.Errorf("waiting for a place: %v after %v", err, time.Since(began))
		}
		p.Give()
		p.Give()
		defer func() {
			if recover() == nil {
				t.Error("a place that nobody took was given back")
			}
		}()
		p.Give()
	})
}
