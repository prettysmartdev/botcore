package engine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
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

// waited is a store whose submits wait until another instance decides them.
type waited struct {
	store.Store
	decided atomic.Bool
}

func (*waited) SetLease(time.Duration)   {}
func (*waited) SetQueue(driver.Queue)    {}
func (*waited) Notifier() store.Notifier { return nil }
func (*waited) CatchUps(n int) int       { return n }

func (*waited) Submit(context.Context, string, store.Submission) (own store.Submitted, others []store.Submitted, _ error) {
	return store.Submitted{ID: "row", Turn: model.Turn{ID: "row", Status: model.TurnPending}}, nil, nil
}

func (*waited) MoveInbox(context.Context, string, int) ([]store.Submitted, error) {
	return nil, store.ErrLocked
}

func (*waited) Withdraw(context.Context, string) (bool, error) { return true, nil }

func (w *waited) Decisions(context.Context, []string) (map[string]store.Submitted, error) {
	if !w.decided.Load() {
		return nil, nil
	}
	return map[string]store.Submitted{"row": {Turn: model.Turn{ID: "turn", Status: model.TurnQueued}}}, nil
}

// What another instance says about submits makes this one look at once, and not
// with the next poll. What it says itself doesn't: it has told its calls already.
func TestHearsOfDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &waited{}
		e, err := New(st, Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 1)
		go func() {
			d, err := e.Submit(t.Context(), "thread", store.Submission{})
			got <- fmt.Sprint(d.Turn.ID, err)
		}()
		time.Sleep(2*time.Second + 50*time.Millisecond) // it polls every 250 ms by now
		st.decided.Store(true)
		e.heard(bus.Decided, true)
		time.Sleep(10 * time.Millisecond)
		select {
		case s := <-got:
			t.Fatalf("its own message made it poll: %s", s)
		default:
		}
		e.heard(bus.Decided, false)
		time.Sleep(10 * time.Millisecond)
		select {
		case s := <-got:
			if s != "turn<nil>" {
				t.Errorf("got %s; want the turn", s)
			}
		default:
			t.Error("the message of another instance didn't make it poll")
		}
	})
}
