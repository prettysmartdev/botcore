package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/tenants"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// small is an engine on a Postgres with few connections, which nobody runs. A
// submit waits as long as the test does.
func small(t *testing.T, conns int32) (*rig, *pgxpool.Pool) {
	t.Helper()
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg := db.Pool().Config()
	cfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := postgres.New(pool)
	t.Cleanup(st.Close)
	tuning := config.Tuned()
	tuning.SubmitWait = 2 * time.Minute
	e, err := engine.New(st, engine.Filled(engine.Options{LeaseTTL: time.Hour, Workers: 1, MaxAttempts: 3, Tree: model.DefaultTreeLimits,
		Tuning: tuning, Logger: slog.New(slog.DiscardHandler)}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(func() { cancel(); e.Close() })
	return &rig{T: t, ctx: ctx, db: db, st: st, e: e}, pool
}

// whileLocked runs fn while another transaction has the threads locked, and each
// has some submits that wait. After that, all of these are turns.
func (r *rig) whileLocked(threads []string, each int, fn func()) {
	r.Helper()
	room := tenants.New(10000).Room
	var wg sync.WaitGroup
	r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
		for _, id := range threads {
			if err := dbtest.ExecTx(r.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, id); err != nil {
				return err
			}
			for range each {
				wg.Go(func() {
					if d, err := r.e.Submit(r.ctx, id, store.Submission{Room: room}); err != nil || !d.Created || d.Turn.Status != model.TurnQueued {
						r.Errorf("a submit that waited: %+v, %v", d, err)
					}
				})
			}
		}
		await.Until(r, "all submits to wait", func() bool {
			var n int
			r.db.Row(r, []any{&n}, `SELECT count(*) FROM inbox WHERE decided_at IS NULL`)
			return n == len(threads)*each
		})
		fn()
		return nil
	}))
	wg.Wait()
	for _, id := range threads {
		var n int
		if r.db.Row(r, []any{&n}, `SELECT count(*) FROM turns WHERE thread_id = $1`, id); n != each {
			r.Errorf("a thread has %d turns; want %d", n, each)
		}
	}
}

func (r *rig) threads(n int) (out []string) {
	for range n {
		out = append(out, r.thread("agent"))
	}
	return out
}

// However many submits wait, nearly all the time none has a connection.
func TestWaitingSubmitsHoldNoConnection(t *testing.T) {
	const conns = 6
	r, pool := small(t, conns)
	r.whileLocked(r.threads(40), 5, func() {
		var none, samples int
		var most int32
		for began := time.Now(); time.Since(began) < 3*time.Second; time.Sleep(10 * time.Millisecond) {
			n := pool.Stat().AcquiredConns()
			most = max(most, n)
			if samples++; n == 0 {
				none++
			}
		}
		t.Logf("%d of %d samples found no connection in use, and the most were %d", none, samples, most)
		await.Until(r, "no connection to be in use", func() bool { return pool.Stat().AcquiredConns() == 0 })
		// It is nearly all of them on a machine that does nothing else.
		if none*10 < samples {
			t.Errorf("only %d of %d samples found no connection in use", none, samples)
		}
		// A few that try threads and one that asks for decisions.
		if most == conns {
			t.Errorf("submits that wait use all %d connections at once", most)
		}
	})
}

// However many submits wait for locked threads, other work goes on as if they
// weren't there: many that wait for one thread, and some for each of many.
func TestSubmitsToLockedThreadsHoldUpNoOther(t *testing.T) {
	for _, tc := range []struct{ threads, each int }{{1, 200}, {40, 3}} {
		t.Run(fmt.Sprintf("%dx%d", tc.threads, tc.each), func(t *testing.T) {
			r, _ := small(t, 5)
			free := r.thread("agent")
			other, _ := r.submit("agent")
			lease, err := r.st.Claim(r.ctx, other, "w", time.Hour)
			if err != nil || lease == nil {
				t.Fatalf("claiming a thread: %v, %v", lease, err)
			}
			r.whileLocked(r.threads(tc.threads), tc.each, func() {
				const writes = 15
				var worst, all time.Duration
				for range writes {
					began := time.Now()
					r.ok(r.st.Fenced(r.ctx, *lease, func(f store.Fenced) error {
						_, err := f.Append(r.ctx, "", "", model.NewEvent{Type: "e"})
						return err
					}))
					took := time.Since(began)
					worst, all = max(worst, took), all+took
				}
				t.Logf("a write to another thread takes %v, and at most %v", all/writes, worst)
				// It takes a millisecond or so without them, and some seconds if they
				// have all the connections.
				if all/writes > time.Second {
					t.Errorf("a write to another thread takes %v", all/writes)
				}
				began := time.Now()
				_, err := r.e.Submit(r.ctx, free, store.Submission{})
				r.ok(err)
				if took := time.Since(began); took > 5*time.Second {
					t.Errorf("a submit to another thread took %v", took)
				}
			})
		})
	}
}
