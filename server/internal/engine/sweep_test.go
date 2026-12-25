package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// hiccup is a store that can't list the inbox a few times.
type hiccup struct {
	store.Store
	left atomic.Int32
}

func (h *hiccup) InboxThreads(ctx context.Context, limit int) ([]string, error) {
	if h.left.Add(-1) >= 0 {
		return nil, errors.New("a hiccup")
	}
	return h.Store.InboxThreads(ctx, limit)
}

// The sweep interval says how often to look without being told, and not how long to
// wait after a failure. So with a long one, what failed once is still done soon.
func TestSweepIntervalDrivesOnlyLooks(t *testing.T) {
	sent := make(chan string, 10)
	refuse := atomic.Bool{}
	refuse.Store(true)
	h := &hiccup{}
	h.left.Store(2)
	r := newRigOn(t, func(o *engine.Options) {
		blind(o)
		o.Outbox = []outbox.Target{{Name: "b", Queues: []string{"mail"}, Send: func(_ context.Context, _ string, j driver.Job) error {
			sent <- j.ID
			if refuse.Swap(false) {
				return errors.New("not now")
			}
			return nil
		}}}
	}, func(st store.Store) store.Store { h.Store = st; return h })
	rn := r.connect("r1", "agent", "v1", 5)

	// The inbox, which fails when the engine starts.
	thread := r.thread("agent")
	r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
		_, err := r.db.Store.SubmitIn(r.ctx, tx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}, Room: dbtest.Room(100)})
		return err
	}))
	a := rn.assignment()

	// The outbox.
	_, err := r.e.Turns.Begin(r.ctx, a.Lease, a.Turn.ID, "s", turn.Spec{Effect: model.EffectPure})
	r.ok(err)
	_, err = r.e.Turns.Commit(r.ctx, a.Lease, a.Turn.ID, "s", json.RawMessage(`1`), nil, nil, nil, []model.OutboxJob{{Queue: "mail"}})
	r.ok(err)
	var ids [2]string
	for i := range ids {
		select {
		case ids[i] = <-sent:
		case <-time.After(patience):
			t.Fatalf("the job was sent %d times; want it again after a refusal", i)
		}
	}
	if ids[0] != ids[1] {
		t.Errorf("sent the jobs %v; want the same one twice", ids)
	}
}
