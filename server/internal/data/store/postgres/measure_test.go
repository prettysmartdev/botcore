package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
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

// measured skips a test that only prints numbers, unless they are asked for.
func measured(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_MEASURE") == "" {
		t.Skip("set BOTCORE_TEST_MEASURE=1 to measure")
	}
}

// What one look for work costs while 100,000 threads are ready:
//
//	BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/postgres -run TestMeasureReady -v
func TestMeasureReady(t *testing.T) {
	measured(t)
	const threads = 100_000
	for _, tenants := range []int{1, 1000, threads} {
		t.Run(fmt.Sprint(tenants, " tenants"), func(t *testing.T) {
			ctx := t.Context()
			db := dbtest.Postgres(t)
			if err := db.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for _, sql := range []string{
				fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, next_turn, ready_at)
					SELECT id, id, 'tenant' || i %% %[2]d, 'tenant' || i %% %[2]d || '/', 'r', '{}', 2,
						clock_timestamp() - (%[1]d - i) * interval '1 millisecond'
					FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, %[1]d) i) s`, threads, tenants),
				`INSERT INTO turns (thread_id, tenant, root_id, n, input) SELECT id, tenant, root_id, 1, '[]' FROM threads`,
				`VACUUM ANALYZE threads`, `VACUUM ANALYZE turns`,
			} {
				db.Exec(t, sql)
			}
			rows, err := db.Pool().Query(ctx, `EXPLAIN (ANALYZE, BUFFERS) `+postgres.ReadyQuery,
				postgres.ReadyArgs([]store.RuntimeVersion{{Name: "r"}}, nil, 64, 4)...)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				if s := strings.TrimSpace(line); strings.HasPrefix(s, "Buffers") || !strings.Contains(s, "(") || strings.HasPrefix(s, "Execution") || testing.Verbose() {
					t.Log(line)
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			const looks = 50
			start := time.Now()
			for range looks {
				if w, err := db.Store.Ready(ctx, []store.RuntimeVersion{{Name: "r"}}, nil, 64, 4); err != nil || len(w) == 0 {
					t.Fatal(len(w), err)
				}
			}
			t.Logf("one look takes %v on average", time.Since(start)/looks)
		})
	}
}

// What the metrics ask the database every 15 seconds, with 2 million threads of 100,000
// tenants that each have a turn, of which some haven't ended:
//
//	BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/postgres -run TestMeasureDepths -v
func TestMeasureDepths(t *testing.T) {
	measured(t)
	const threads, tenants, named = 2_000_000, 100_000, 600
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, next_turn)
		SELECT id, id, 'tenant' || i %% %[2]d, 'tenant' || i %% %[2]d || '/', 'r', '{}', 2
		FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, %[1]d) i) s`, threads, tenants))
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, input, status) SELECT id, tenant, root_id, 1, '[]', 'done' FROM threads`)
	last := 0
	for _, open := range []int{1000, 100_000, 1_000_000} {
		db.Exec(t, `UPDATE turns SET status = 'queued' WHERE id IN (SELECT id FROM turns WHERE status = 'done' LIMIT $1::int)`, open-last)
		db.Exec(t, `UPDATE threads SET ready_at = clock_timestamp() WHERE ready_at IS NULL AND id IN (SELECT thread_id FROM turns WHERE status = 'queued')`)
		last = open
		db.Exec(t, `VACUUM (ANALYZE, PARALLEL 0) threads`)
		db.Exec(t, `VACUUM (ANALYZE, PARALLEL 0) turns`)
		for name, query := range map[string]string{"unfinished": postgres.UnfinishedQuery, "waiting": postgres.WaitingQuery} {
			rows, err := db.Pool().Query(ctx, `EXPLAIN (ANALYZE, BUFFERS) `+query, named)
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				if strings.Contains(line, "Scan") || strings.Contains(line, "Heap Fetches") || strings.Contains(line, "Execution") {
					t.Logf("%-10s %s", name, strings.TrimSpace(line))
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
		}
		var took []time.Duration
		for range 11 {
			start := time.Now()
			d, err := db.Store.Depths(ctx, named)
			if err != nil || len(d.Unfinished) == 0 || len(d.Ready) == 0 {
				t.Fatal(len(d.Unfinished), len(d.Ready), err)
			}
			took = append(took, time.Since(start))
		}
		slices.Sort(took)
		t.Logf("with %d turns that haven't ended, all of it takes %v, and %v at most", open, took[len(took)/2], took[len(took)-1])
	}
}

// What the one advisory lock costs that everybody who stores events takes, with
// as many writers at once as there are, each on a thread of its own. The feed's
// lock is shared, so nobody waits for it, but all touch the same entry of the
// server's table of locks. "lock alone" is a transaction with nothing but that
// lock, and "own locks" the same where each has another one.
//
//	BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/postgres -run TestMeasureWriters -v
func TestMeasureWriters(t *testing.T) {
	measured(t)
	for _, writers := range []int{1, 4, 16, 64} {
		t.Run(fmt.Sprint(writers, " writers"), func(t *testing.T) {
			db := dbtest.Postgres(t)
			if err := db.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			cfg := db.Pool().Config()
			name := "measure_" + cfg.ConnConfig.RuntimeParams["search_path"]
			cfg.ConnConfig.RuntimeParams["application_name"] = name
			cfg.MaxConns, cfg.MinConns = int32(writers+1), int32(writers)
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			st := postgres.New(pool)
			defer st.Close()
			leases := make([]model.Lease, writers)
			for i := range leases {
				th, err := st.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := st.Submit(t.Context(), th.ID, store.Submission{}); err != nil {
					t.Fatal(err)
				}
				l, err := st.Claim(t.Context(), th.ID, "w", time.Hour)
				if err != nil || l == nil {
					t.Fatal(l, err)
				}
				leases[i] = *l
			}
			bare := func(key func(int) int) func(context.Context, int) error {
				return func(ctx context.Context, i int) error {
					_, err := pool.Exec(ctx, fmt.Sprintf(`BEGIN; SELECT pg_advisory_xact_lock_shared(1, %d); COMMIT`, key(i)))
					return err
				}
			}
			for _, load := range []struct {
				name string
				do   func(context.Context, int) error
			}{
				{"events", func(ctx context.Context, i int) error {
					return st.Fenced(ctx, leases[i], func(f store.Fenced) error {
						_, err := f.Append(ctx, "", "", model.NewEvent{Type: "e"})
						return err
					})
				}},
				{"lock alone", bare(func(int) int { return 0 })},
				{"own locks", bare(func(i int) int { return i })},
			} {
				measureLoad(t, db.Pool(), name, load.name, writers, load.do)
			}
		})
	}
}

// measureLoad runs do on n goroutines for a while, and logs how often it ran and
// what the sessions waited for.
func measureLoad(t *testing.T, watch *pgxpool.Pool, app, name string, n int, do func(context.Context, int) error) {
	t.Helper()
	const span = 5 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), span)
	defer cancel()
	var done atomic.Int64
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				if err := do(ctx, i); err == nil {
					done.Add(1)
				} else if ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Error(err)
					return
				}
			}
		})
	}
	waits, all := map[string]int{}, 0
	for ctx.Err() == nil {
		rows, err := watch.Query(ctx, `SELECT coalesce(wait_event_type || ':' || wait_event, 'on the CPU, or waiting for one'), count(*)::int
			FROM pg_stat_activity WHERE application_name = $1 GROUP BY 1`, app)
		if err != nil {
			break
		}
		var event string
		var count int
		for rows.Next() {
			if rows.Scan(&event, &count) == nil {
				waits[event] += count
				all += count
			}
		}
		rows.Close()
		time.Sleep(5 * time.Millisecond) // between samples
	}
	wg.Wait()
	t.Logf("%-10s %3d writers: %6.0f a second", name, n, float64(done.Load())/span.Seconds())
	for _, event := range slices.SortedFunc(maps.Keys(waits), func(a, b string) int { return waits[b] - waits[a] }) {
		t.Logf("  %5.1f%% %s", 100*float64(waits[event])/float64(all), event)
	}
}
