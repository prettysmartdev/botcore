package scaling_test

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

func TestNeeds(t *testing.T) {
	p := scaling.Policy{Min: 0, Max: 10, Slots: 5, MaxWait: time.Minute}
	for name, tt := range map[string]struct {
		policy func(*scaling.Policy)
		load   scaling.Load
		want   int32
	}{
		"nothing":                  {nil, scaling.Load{}, 0},
		"nothing, with a minimum":  {func(p *scaling.Policy) { p.Min = 2 }, scaling.Load{}, 2},
		"one turn":                 {nil, scaling.Load{Ready: 1}, 1},
		"a full pod":               {nil, scaling.Load{Ready: 5}, 1},
		"one more than a pod":      {nil, scaling.Load{Ready: 6}, 2},
		"running counts":           {nil, scaling.Load{Ready: 1, Running: 5}, 2},
		"only running":             {nil, scaling.Load{Running: 1}, 1},
		"more than the maximum":    {nil, scaling.Load{Ready: 1000}, 10},
		"more than an int32 holds": {nil, scaling.Load{Ready: 1 << 40}, 10},
		"a short wait":             {nil, scaling.Load{Ready: 6, Oldest: 59 * time.Second}, 2},
		"a long wait":              {nil, scaling.Load{Ready: 6, Oldest: time.Minute}, 3},
		"a very long wait":         {nil, scaling.Load{Ready: 6, Oldest: time.Hour}, 4},
		"a wait that nobody minds": {func(p *scaling.Policy) { p.MaxWait = 0 }, scaling.Load{Ready: 6, Oldest: time.Hour}, 2},
		"an age without a turn":    {nil, scaling.Load{Running: 6, Oldest: time.Hour}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			p := p
			if tt.policy != nil {
				tt.policy(&p)
			}
			if got := p.Needs(tt.load); got != tt.want {
				t.Errorf("needs %d pods, want %d", got, tt.want)
			}
		})
	}
}

// TestDecide plays a pool through time. Each step is what is known at a second, and how
// many pods there should be after it.
func TestDecide(t *testing.T) {
	type step struct {
		at    int
		ready int64 // -1 is unknown
		want  int32
	}
	for name, tt := range map[string]struct {
		min, start int32
		steps      []step
	}{
		"up at once":             {1, 1, []step{{0, 50, 10}}},
		"from zero and back":     {0, 0, []step{{0, 0, 0}, {5, 1, 1}, {10, 0, 1}, {60, 0, 1}, {70, 0, 0}}},
		"down after the window":  {1, 8, []step{{0, 5, 8}, {59, 5, 8}, {60, 5, 1}}},
		"down to the most since": {1, 8, []step{{0, 5, 8}, {30, 25, 8}, {50, 5, 8}, {60, 5, 5}, {61, 5, 5}, {121, 5, 1}}},
		"up again starts over":   {1, 4, []step{{0, 5, 4}, {30, 20, 4}, {59, 5, 4}, {60, 5, 4}, {119, 5, 1}}},
		"unknown keeps":          {0, 4, []step{{0, -1, 4}, {600, -1, 4}}},
		"unknown starts over":    {0, 4, []step{{0, 0, 4}, {59, -1, 4}, {60, 0, 4}, {119, 0, 4}, {120, 0, 0}}},
		"unknown from zero":      {0, 0, []step{{0, -1, 0}}},
		"unknown below the min":  {2, 0, []step{{0, -1, 2}}},
		"above the max":          {1, 12, []step{{0, -1, 10}}},
	} {
		t.Run(name, func(t *testing.T) {
			p := scaling.Policy{Min: tt.min, Max: 10, Slots: 5, Down: time.Minute}
			begin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			pods, w := tt.start, scaling.Window{}
			for _, s := range tt.steps {
				var l *scaling.Load
				if s.ready >= 0 {
					l = &scaling.Load{Ready: s.ready}
				}
				if pods, w = p.Decide(begin.Add(time.Duration(s.at)*time.Second), pods, l, w); pods != s.want {
					t.Fatalf("after %d s there are %d pods, want %d", s.at, pods, s.want)
				}
			}
		})
	}
}
