package engine

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// given keeps the queue that the engine gives the store.
type given struct {
	store.Store
	q driver.Queue
}

func (g *given) SetQueue(q driver.Queue) { g.q = q }

// named is a driver with a name of its choice.
type named struct {
	*queuetest.Throwaway
	name string
}

func (n named) Info() driver.QueueInfo { return driver.QueueInfo{Name: n.name} }

// Wakes go to the other instances over the bus only if no driver carries them.
// What a driver calls itself says nothing about that.
func TestWhoTellsOtherInstances(t *testing.T) {
	throwaway := queuetest.NewThrowaway(t, queuetest.Modes[0])
	for name, tc := range map[string]struct {
		queue driver.Queue
		want  bool
	}{
		"the built-in queue":         {nil, true},
		"a driver":                   {throwaway, false},
		"a driver named \"builtin\"": {named{throwaway, "builtin"}, false},
	} {
		st := &given{Store: dbtest.Open(t).Store}
		if _, err := New(st, Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1, Queue: tc.queue}); err != nil {
			t.Fatal(err)
		}
		if _, tells := st.q.(tellingQueue); tells != tc.want {
			t.Errorf("%s: the engine tells others of wakes: %v; want %v", name, tells, tc.want)
		}
	}
}
