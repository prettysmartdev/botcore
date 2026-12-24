package engine_test

import (
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// submitIn submits in a transaction of an app, which is committed.
func (r *rig) submitIn(thread string, in store.Submission) (id string) {
	r.Helper()
	r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
		sent, err := r.st.SubmitIn(r.ctx, tx, thread, in)
		id = sent.Turn.ID
		return err
	}))
	return id
}

func (r *rig) thread(runtime string) string {
	r.Helper()
	th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtime})
	r.ok(err)
	return th.ID
}

// A turn from an app's transaction runs soon after the commit, although nobody
// tells the engine and its sweep is far away.
func TestAppsSubmitRuns(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	rn := r.connect("w", "agent", "", 1)
	thread := r.thread("agent")
	for range 3 {
		id := r.submitIn(thread, store.Submission{})
		a := rn.assignment()
		if a.Turn.ID != id {
			t.Fatalf("turn %s runs; want %s", a.Turn.ID, id)
		}
		rn.finish(a)
	}
}
