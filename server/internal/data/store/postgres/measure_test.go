package postgres_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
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
				`INSERT INTO turns (thread_id, tenant, n, input) SELECT id, tenant, 1, '[]' FROM threads`,
				`VACUUM ANALYZE threads`, `VACUUM ANALYZE turns`,
			} {
				db.Exec(t, sql)
			}
			rows, err := db.Pool().Query(ctx, `EXPLAIN (ANALYZE, BUFFERS) `+postgres.ReadyQuery, readyArgs()...)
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

func readyArgs() []any {
	return []any{[]string{"r"}, []string{""}, 64, 4, []string{}, []string{""}}
}
