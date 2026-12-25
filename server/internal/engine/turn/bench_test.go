package turn_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// median reports the median and the 99th percentile of some times.
func median(b *testing.B, name string, took []time.Duration) {
	slices.Sort(took)
	b.ReportMetric(float64(took[len(took)/2].Microseconds()), name+"-p50-µs")
	b.ReportMetric(float64(took[len(took)*99/100].Microseconds()), name+"-p99-µs")
}

// benchTree is a store on a pool for so many calls at once, and a root with a
// turn that runs and children that each have a lease and no turn that waits.
func benchTree(b *testing.B, children, callers int) (*dbtest.DB, *postgres.Store, model.Lease, string, []model.Lease) {
	ctx := b.Context()
	ok := func(err error) {
		b.Helper()
		if err != nil {
			b.Fatal(err)
		}
	}
	db := dbtest.Postgres(b)
	ok(db.Migrate(ctx))
	cfg := db.Pool().Config()
	cfg.MaxConns = int32(max(callers+1, 4))
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ok(err)
	b.Cleanup(pool.Close)
	s := postgres.New(pool)
	b.Cleanup(s.Close)
	s.SetLease(time.Minute)
	root, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	ok(err)
	sent, _, err := s.Submit(ctx, root.ID, store.Submission{})
	ok(err)
	full := model.Capabilities{Replay: true, Steer: true, Park: true}
	lease, err := s.Claim(ctx, root.ID, "w", time.Hour)
	ok(err)
	leases := make([]model.Lease, children)
	ok(s.Fenced(ctx, *lease, func(f store.Fenced) error {
		if _, err := f.StartTurn(ctx, sent.Turn.ID, "v", full); err != nil {
			return err
		}
		for i := range leases {
			c, err := f.Spawn(ctx, store.NewChild{Turn: sent.Turn.ID, Key: fmt.Sprint(i), Runtime: "r"})
			if err != nil {
				return err
			}
			leases[i].Thread = c.ID
		}
		return nil
	}))
	for i := range leases {
		l, err := s.Claim(ctx, leases[i].Thread, "w", time.Hour)
		ok(err)
		leases[i] = *l
	}
	return db, s, *lease, sent.Turn.ID, leases
}

// BenchmarkTreeWrite is what the start and the end of a child's turn take, with
// one child, with 64 of which one works, and with 64 that all do:
//
//	go test ./internal/engine/turn -run '^$' -bench TreeWrite -benchtime 2000x
func BenchmarkTreeWrite(b *testing.B) {
	for _, bc := range []struct{ children, callers int }{{1, 1}, {64, 1}, {64, 64}} {
		b.Run(fmt.Sprintf("Children=%d/AtOnce=%d", bc.children, bc.callers), func(b *testing.B) {
			ctx := b.Context()
			_, s, _, _, leases := benchTree(b, bc.children, bc.callers)
			turns, err := turn.New(s, turn.Options{LeaseTTL: time.Minute, MaxAttempts: 3, Tree: model.DefaultTreeLimits})
			if err != nil {
				b.Fatal(err)
			}
			rt := turn.Runtime{Version: "v", Caps: model.Capabilities{Replay: true, Steer: true, Park: true}}
			var mu sync.Mutex
			var accepts, ends []time.Duration
			var wg sync.WaitGroup
			b.ResetTimer()
			for c := range bc.callers {
				wg.Go(func() {
					// The spawn gave each child a first turn.
					offer, err := turns.Next(ctx, leases[c], rt)
					for n := c; n < b.N && err == nil; n += bc.callers {
						began := time.Now()
						if _, _, err = turns.Accept(ctx, leases[c], offer.Turn, rt); err != nil {
							break
						}
						accepted := time.Now()
						if _, err = turns.End(ctx, leases[c], offer.Turn, model.TurnDone, nil, "", nil); err != nil {
							break
						}
						ended := time.Now()
						mu.Lock()
						accepts, ends = append(accepts, accepted.Sub(began)), append(ends, ended.Sub(accepted))
						mu.Unlock()
						if _, _, err = s.Submit(ctx, leases[c].Thread, store.Submission{}); err == nil {
							offer, err = turns.Next(ctx, leases[c], rt)
						}
					}
					if err != nil {
						b.Error(err)
					}
				})
			}
			wg.Wait()
			b.StopTimer()
			if !b.Failed() {
				median(b, "accept", accepts)
				median(b, "end", ends)
			}
		})
	}
}

// BenchmarkSpawn is what a spawn takes, its look at the limits included, in a tree
// with 200 threads that have work and none or many that have finished:
//
//	go test ./internal/engine/turn -run '^$' -bench Spawn -benchtime 1000x
func BenchmarkSpawn(b *testing.B) {
	for _, finished := range []int{0, 10_000} {
		b.Run(fmt.Sprint("Finished=", finished), func(b *testing.B) {
			ctx := b.Context()
			db, s, root, first, _ := benchTree(b, 0, 1)
			for _, sql := range []string{
				`INSERT INTO threads (id, parent_id, root_id, depth, tenant, scope, runtime, labels, next_turn)
				SELECT gen_random_uuid(), $1, $1, 1, 'acme', 'acme/', 'r', '{}', 2 FROM generate_series(1, 200 + $2::int)`,
				`INSERT INTO turns (thread_id, tenant, root_id, parent_id, n, input, status)
				SELECT id, tenant, root_id, parent_id, 1, '[]', CASE WHEN row_number() OVER () <= 200 THEN 'queued' ELSE 'done' END
				FROM threads WHERE root_id = $1 AND parent_id IS NOT NULL AND $2::int >= 0`,
			} {
				db.Exec(b, sql, root.Thread, finished)
			}
			db.Exec(b, `ANALYZE threads`)
			db.Exec(b, `ANALYZE turns`)
			var took []time.Duration
			b.ResetTimer()
			for n := range b.N {
				var child string
				began := time.Now()
				err := s.Fenced(ctx, root, func(f store.Fenced) error {
					if _, _, err := f.TreeSize(ctx); err != nil {
						return err
					}
					c, err := f.Spawn(ctx, store.NewChild{Turn: first, Key: fmt.Sprint(n), Runtime: "r"})
					child = c.ID
					return err
				})
				took = append(took, time.Since(began))
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				db.Exec(b, `UPDATE turns SET status = 'done' WHERE thread_id = $1`, child)
				b.StartTimer()
			}
			b.StopTimer()
			median(b, "spawn", took)
		})
	}
}
