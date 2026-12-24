package engine_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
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

// ends lists what the thread's log has of the ends of turns.
func (r *rig) ends(thread string) (out []string) {
	r.Helper()
	events, _, err := r.st.Events(r.ctx, thread, 0, 1000)
	r.ok(err)
	for _, e := range events {
		if e.Type == model.EventTurnEnded {
			var d struct{ Status, Error, Code string }
			r.ok(json.Unmarshal(e.Data, &d))
			out = append(out, fmt.Sprintf("%s %s %s %v", e.TurnID, d.Status, d.Code, d.Error != ""))
		}
	}
	return out
}

// The log says once that a turn was refused: with nobody connected, and if a
// runner has the thread, when its turn ends or while it holds the thread idle.
func TestRefusedTurnIsInTheLog(t *testing.T) {
	r := newRig(t, nil)
	refuse := func(thread string) string {
		t.Helper()
		var id string
		// A limit that shrank does what a race does.
		r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
			sent, err := r.st.SubmitIn(r.ctx, tx, thread, store.Submission{Key: "k"})
			if err == nil {
				id = sent.Turn.ID
				err = dbtest.ExecTx(r.ctx, tx, `UPDATE inbox SET max_tenant = 1 WHERE id = $1`, id)
			}
			return err
		}))
		return id
	}
	has := func(thread, id string, n int) {
		t.Helper()
		want := id + " failed busy true"
		r.eventually("the end of the refused turn", func() bool { return slices.Contains(r.ends(thread), want) })
		if got := r.ends(thread); len(got) != n {
			t.Fatalf("the log has the ends %q; want %d", got, n)
		}
	}
	r.submit("nobody has it") // the tenant's one place
	quiet := r.thread("other")
	has(quiet, refuse(quiet), 1)

	rn := r.connect("w", "agent", "", 1)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	id := refuse(thread)
	r.eventually("the refusal", func() bool {
		var n int
		r.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE id = $1 AND status = 'failed'`, id)
		return n == 1
	})
	if got := r.ends(thread); len(got) != 0 {
		t.Fatalf("the log has %q, and only the runner may write to it", got)
	}
	rn.end(a)
	has(thread, id, 2)
	// The runner holds the thread now, hears that there is something, and asks.
	id = refuse(thread)
	if w := rn.next(); w.Wake == nil || w.Wake.Thread != thread {
		t.Fatalf("the runner was sent %+v; want a wake", w)
	}
	next, err := r.e.Turns.Next(r.ctx, a.Lease, a.Turn.ID, turn.Runtime{})
	r.ok(err)
	if next != nil {
		t.Fatalf("the runner got turn %s; want none", next.Turn.ID)
	}
	has(thread, id, 3)
}
