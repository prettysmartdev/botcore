package postgres_test

import (
	"crypto/rand"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// BenchmarkSubmit is how many submits an instance stores while 32 run at once,
// each to a thread of its own: for one tenant, for a tenant each, and for one
// tenant that stays within the last places under its limit:
//
//	go test ./internal/data/store/postgres -run '^$' -bench Submit -benchtime 5s
func BenchmarkSubmit(b *testing.B) {
	const callers = 32
	for _, bc := range []struct {
		name                   string
		tenants, limit, before int
		each                   int // submits of a caller before their turns end
	}{
		{"OneTenant", 1, 10000, 0, 50},
		{"TenantEach", callers, 10000, 0, 50},
		{"NearTheLimit", 1, 10 * callers, 9 * callers, 1},
	} {
		b.Run(bc.name, func(b *testing.B) {
			ctx := b.Context()
			db := dbtest.Postgres(b)
			if err := db.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			cfg := db.Pool().Config()
			cfg.MaxConns = callers + 1
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			s := postgres.New(pool)
			defer s.Close()
			threads := make([]string, callers)
			for i := range threads {
				th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{fmt.Sprint("tenant", i%bc.tenants)}, Runtime: "r"})
				if err != nil {
					b.Fatal(err)
				}
				threads[i] = th.ID
			}
			for range bc.before {
				if _, _, err := s.Submit(ctx, threads[0], store.Submission{Key: rand.Text()}); err != nil {
					b.Fatal(err)
				}
			}
			var left atomic.Int64
			left.Store(int64(b.N))
			var wg sync.WaitGroup
			b.ResetTimer()
			for _, thread := range threads {
				wg.Go(func() {
					for n := 1; left.Add(-1) >= 0; n++ {
						if _, _, err := s.Submit(ctx, thread, store.Submission{MaxQueued: 1000, MaxTenant: bc.limit}); err != nil {
							b.Error(err)
							return
						}
						if n%bc.each == 0 { // as if they had run
							if _, err := pool.Exec(ctx, `UPDATE turns SET status = 'done' WHERE thread_id = $1 AND status = 'queued' AND key IS NULL`, thread); err != nil {
								b.Error(err)
								return
							}
						}
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "submits/s")
		})
	}
}
