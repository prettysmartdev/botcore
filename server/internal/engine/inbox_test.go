package engine_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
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

// movers is a store that counts how often each thread's rows were to be moved.
type movers struct {
	store.Store
	mu   sync.Mutex
	seen map[string]int
}

func (m *movers) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.seen == nil {
			m.seen = map[string]int{}
		}
		m.seen[thread]++
	}()
	return m.Store.MoveInbox(ctx, thread, limit)
}

// tries is how many of them are over.
func (m *movers) tries(thread string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[thread]
}

// A transaction that hangs with one thread locked keeps only that thread's rows
// in the inbox.
func TestLockedThreadHoldsUpNoOther(t *testing.T) {
	st := &movers{}
	r := newRigOn(t, nil, func(s store.Store) store.Store { st.Store = s; return st })
	if r.db.Pool() == nil {
		t.Skip("SQLite locks no threads")
	}
	moved := func(turn string) func() bool {
		return func() (yes bool) {
			r.db.Row(t, []any{&yes}, `SELECT EXISTS (SELECT 1 FROM turns WHERE id = $1)`, turn)
			return yes
		}
	}
	locked, other := r.thread("agent"), r.thread("agent")
	var stuck []string
	r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
		if err := dbtest.ExecTx(r.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, locked); err != nil {
			return err
		}
		stuck = []string{r.submitIn(locked, store.Submission{}), r.submitIn(locked, store.Submission{})}
		await.Until(t, "the locked thread to be tried twice", func() bool { return st.tries(locked) >= 2 })
		began := time.Now()
		for range 3 {
			await.Until(r, "the other thread's row to be moved", moved(r.submitIn(other, store.Submission{})))
		}
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("three rows of another thread took %v", took)
		}
		if moved(stuck[0])() {
			t.Error("a row of the locked thread was moved")
		}
		return nil
	}))
	for i, turn := range stuck {
		await.Until(r, "the locked thread's row to be moved", moved(turn))
		var n int
		r.db.Row(t, []any{&n}, `SELECT n FROM turns WHERE id = $1`, turn)
		if n != i+1 {
			t.Errorf("row %d of the locked thread is turn %d", i+1, n)
		}
	}
}
