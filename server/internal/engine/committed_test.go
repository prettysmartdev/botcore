package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// blind is an engine that finds nothing by itself for as long as a test takes.
func blind(o *engine.Options) {
	o.LeaseTTL, o.SweepInterval, o.PollInterval = time.Hour, time.Hour, time.Hour
}

// Whoever writes to the store that the engine was given, a commit is announced. So no
// operation can forget it by going past the engine.
func TestWriteThroughTheStoreIsAnnounced(t *testing.T) {
	r := newRig(t, blind)
	rn := r.connect("r1", "agent", "v1", 1)
	r.submit("agent") // through the store as well
	a := rn.assignment()
	reader, _ := r.follow(model.Selector{Thread: a.Thread.ID})
	// The first may be found with a look that the start of the turn has caused.
	for n := 1; n <= 5; n++ {
		r.ok(r.st.Fenced(r.ctx, a.Lease, func(f store.Fenced) error {
			_, err := f.Append(r.ctx, a.Turn.ID, "", model.NewEvent{Type: "note"})
			return err
		}))
		await.Until(r, fmt.Sprintf("the reader to get event %d", n), func() bool { return len(reader.types()) == n })
	}

	_, err := r.st.Cancel(r.ctx, model.CancelTarget{Thread: a.Thread.ID})
	r.ok(err)
	rn.cancelOf(a.Turn.ID)
	free := r.thread("agent") // the deletion of one that is held waits for the lease
	r.ok(r.st.Delete(r.ctx, free, false))
	if d := rn.deletion(); d.Thread != free {
		t.Errorf("the runner was told that %s is deleted; want %s", d.Thread, free)
	}
}

// refusing is a driver that takes no wake.
type refusing struct {
	*queuetest.Throwaway
	refused atomic.Int64
}

func (q *refusing) Wake(context.Context, driver.Wake) error {
	q.refused.Add(1)
	return errors.New("the queue is away")
}

// A wake that fails doesn't fail the call that has committed, and keeps back nothing
// else of that commit. The sweep finds the thread.
func TestAFailedWakeFailsNothing(t *testing.T) {
	q := &refusing{Throwaway: queuetest.NewThrowaway(t, queuetest.Modes[0])}
	r := newRig(t, func(o *engine.Options) { o.Queue, o.PollInterval = q, time.Hour })
	rn := r.connect("r1", "agent", "v1", 5)
	thread := r.thread("agent")
	_, err := r.e.Submit(r.ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	r.ok(err)
	a := rn.assignment()
	reader, _ := r.follow(model.Selector{Thread: thread})
	_, err = r.e.Turns.Begin(r.ctx, a.Lease, a.Turn.ID, "child", model.StepSpec{Spawn: &model.Spawn{Runtime: "agent"}}, nil)
	r.ok(err)
	await.Until(r, "the reader to hear of the child", func() bool { return len(reader.types()) > 0 })
	if child := rn.assignment(); child.Thread.ParentID != thread {
		t.Errorf("the runner got thread %s; want the child", child.Thread.ID)
	}
	if q.refused.Load() < 2 {
		t.Errorf("the driver refused %d wakes; want both", q.refused.Load())
	}
}

// A submit can be cancelled while it waits, and turn out as a repeat of a turn that a
// runner has. Then that runner is told.
func TestCancelledRepeatReachesTheRunner(t *testing.T) {
	r := newRig(t, blind)
	rn := r.connect("r1", "agent", "v1", 1)
	thread := r.thread("agent")
	_, err := r.e.Submit(r.ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}, Key: "k"})
	r.ok(err)
	a := rn.assignment()
	r.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, input, mode, key, origin, created_at, cancel_requested)
		VALUES ('00000000-0000-4000-8000-000000000001', $1, 'acme', 'acme/', '[]', 'queue', 'k', $2, $3, true)`,
		thread, store.OriginApp, r.db.Time(time.Now()))
	rn.cancelOf(a.Turn.ID)
}
