package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// BenchmarkSubmit is how many submits an instance stores while 32 run at once,
// each to a thread of its own: for one tenant, for a tenant each, and for one
// tenant that stays within the last places under its limit. The tenants' turns are
// counted ten times a second. With OneCaller it is
// how long one takes that has nobody beside it:
//
//	go test ./internal/data/store/postgres -run '^$' -bench Submit -benchtime 5s
func BenchmarkSubmit(b *testing.B) {
	const many = 32
	for _, bc := range []struct {
		name                            string
		callers, tenants, limit, before int
		each                            int // submits of a caller before their turns end
	}{
		{"OneTenant", many, 1, 10000, 0, 50},
		{"TenantEach", many, many, 10000, 0, 50},
		{"NearTheLimit", many, 1, 10 * many, 9 * many, 1},
		{"OneCaller", 1, 1, 10000, 0, 50},
	} {
		b.Run(bc.name, func(b *testing.B) {
			ctx := b.Context()
			db := dbtest.Postgres(b)
			if err := db.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			cfg := db.Pool().Config()
			cfg.MaxConns = many + 1
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			s := postgres.New(pool)
			defer s.Close()
			threads := make([]string, bc.callers)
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
			in := store.Submission{MaxQueued: 1000, Room: remembered(bc.limit)}
			var left atomic.Int64
			left.Store(int64(b.N))
			var took latencies
			var wg sync.WaitGroup
			b.ResetTimer()
			for _, thread := range threads {
				wg.Go(func() {
					for n := 1; left.Add(-1) >= 0; n++ {
						began := time.Now()
						if _, _, err := s.Submit(ctx, thread, in); err != nil {
							b.Error(err)
							return
						}
						took.add(time.Since(began))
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
			took.report(b)
		})
	}
}

// BenchmarkRefusal is how long a tenant's callers wait to hear that it is full,
// with more and more of them, on 16 connections. Counted has each of them count the
// tenant's turns. Remembered has that done ten times a second, for all of them.
// Locked is that while a transaction has all of the tenant's threads locked:
//
//	go test ./internal/data/store/postgres -run '^$' -bench Refusal -benchtime 5000x
func BenchmarkRefusal(b *testing.B) {
	const limit, conns, threads = 10000, 16, 200
	ctx := b.Context()
	db := dbtest.Postgres(b)
	if err := db.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	cfg := db.Pool().Config()
	cfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	defer s.Close()
	ids := make([]string, threads)
	for i := range ids {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			b.Fatal(err)
		}
		ids[i] = th.ID
	}
	db.Exec(b, `INSERT INTO turns (thread_id, tenant, root_id, n, input)
		SELECT id, tenant, root_id, i, '[]' FROM threads, generate_series(1, $1::int) i`, limit/threads)
	db.Exec(b, `ANALYZE turns`)
	for _, bc := range []struct {
		name   string
		room   func(context.Context, string, store.CountTenant) error
		locked bool
	}{
		{"Counted", dbtest.Room(limit), false},
		{"Remembered", remembered(limit), false},
		{"Locked", remembered(limit), true},
	} {
		for _, callers := range []int{1, 32, 200, 1000} {
			b.Run(fmt.Sprintf("%s/%d", bc.name, callers), func(b *testing.B) {
				if bc.locked {
					defer hold(b, db, ids...)()
				}
				var left, unavailable atomic.Int64
				left.Store(int64(b.N))
				var took latencies
				var wg sync.WaitGroup
				b.ResetTimer()
				for i := range callers {
					wg.Go(func() {
						for n := i; left.Add(-1) >= 0; n++ {
							began := time.Now()
							_, _, err := s.Submit(ctx, ids[n%threads], store.Submission{MaxQueued: 1000, Room: bc.room})
							took.add(time.Since(began))
							switch {
							case errors.Is(err, model.ErrUnavailable):
								unavailable.Add(1)
							case !errors.Is(err, model.ErrBusy):
								b.Errorf("got %v; want busy", err)
								return
							}
						}
					})
				}
				wg.Wait()
				b.StopTimer()
				took.report(b)
				b.ReportMetric(100*float64(unavailable.Load())/float64(b.N), "%unavailable")
			})
		}
	}
}

// remembered is a Submission's Room that counts a tenant ten times a second at
// most.
func remembered(most int) func(context.Context, string, store.CountTenant) error {
	type last struct {
		sync.Mutex
		n  int
		at time.Time
	}
	var tenants sync.Map
	return func(ctx context.Context, tenant string, count store.CountTenant) (err error) {
		v, _ := tenants.LoadOrStore(tenant, &last{})
		l := v.(*last)
		l.Lock()
		defer l.Unlock()
		if time.Since(l.at) > 100*time.Millisecond {
			if l.n, err = count(ctx, most); err != nil {
				return err
			}
			l.at = time.Now()
		}
		if l.n >= most {
			return model.ErrBusy
		}
		return nil
	}
}

// latencies are how long calls took.
type latencies struct {
	mu   sync.Mutex
	took []time.Duration
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.took = append(l.took, d)
}

func (l *latencies) report(b *testing.B) {
	slices.Sort(l.took)
	for _, q := range []int{50, 99} {
		b.ReportMetric(l.took[(len(l.took)-1)*q/100].Seconds()*1000, fmt.Sprintf("p%d-ms", q))
	}
}
