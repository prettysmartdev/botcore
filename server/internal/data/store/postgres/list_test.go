package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// A page of a list reads about as many rows as it returns or may look at, however
// many threads there are.
func TestListPlans(t *testing.T) {
	const tenants, threads, turns, page = 20, 500, 4, 10
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, owner)
		SELECT id, id, 't' || i %% %[1]d, 't' || i %% %[1]d || '/u' || i %% 50 || '/', 'r' || i %% 3, '{}', CASE WHEN i %% 10 = 0 THEN 'w' || i END
		FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, %[2]d) i) s`, tenants, tenants*threads))
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, key, input, status)
		SELECT id, tenant, root_id, i, 'k' || i, '[]', CASE WHEN i % 2 = 0 THEN 'done' ELSE 'queued' END FROM threads, generate_series(1, $1::int) i`, turns)
	db.Exec(t, `INSERT INTO runners (owner, conn, instance, token_id, runner_id, runtimes, max_turns, protocol, connected_at, seen_at)
		SELECT 'w' || i, 'c', 'i', '', 'w' || i, '[]', 1, '2', clock_timestamp(), clock_timestamp() FROM generate_series(1, 2000) i`)
	db.Exec(t, `ANALYZE`)
	read := func(what string, most float64, query string, args ...any) {
		t.Helper()
		var plan []struct{ Plan planNode }
		if err := db.Pool().QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+query, args...).Scan(&plan); err != nil {
			t.Fatal(what, err)
		}
		for _, table := range []string{"threads", "turns", "steps", "signals", "events", "runners"} {
			if n := plan[0].Plan.read(table); n > most {
				t.Errorf("%s reads %v rows of %s; want %v at most:\n%s", what, n, table, most, query)
			}
		}
	}
	var id, scope string
	db.Row(t, []any{&id, &scope}, `SELECT id::text, scope FROM threads WHERE tenant = 't1' ORDER BY id LIMIT 1 OFFSET 3`)
	narrow := model.ParseScope(scope)
	for _, tc := range []struct {
		f    store.ThreadFilter
		most float64
	}{
		{store.ThreadFilter{}, page},
		{store.ThreadFilter{Status: model.ThreadIdle}, page},
		{store.ThreadFilter{IDPrefix: id[:4], Under: model.Scope{"t1"}}, page},
		{store.ThreadFilter{Under: model.Scope{"t1"}}, page},
		{store.ThreadFilter{Under: narrow, Runtime: "r1"}, page},
		{store.ThreadFilter{Runtime: "r1"}, page},
		{store.ThreadFilter{Status: model.ThreadQueued}, page},
		{store.ThreadFilter{Status: model.ThreadQueued, Under: model.Scope{"t1"}}, page},
		// The threads outside of the scope count too.
		{store.ThreadFilter{Status: model.ThreadQueued, Under: narrow}, page},
		{store.ThreadFilter{IDPrefix: "0000", Under: narrow}, page},
	} {
		for _, after := range []store.ThreadPlace{{}, {Key: scope, ID: id}, {Key: "t1", ID: id}} {
			queries, args := postgres.WalkQueries(tc.f, after, page)
			for i, q := range queries {
				read(fmt.Sprintf("%+v after %+v", tc.f, after), tc.most+1, q, args[i]...)
			}
		}
	}
	read("the summaries", page*turns, postgres.SummaryQuery, []string{id, id})
	// One thread with many turns, and turns with many steps.
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, key, input, status)
		SELECT id, tenant, root_id, i, 'k' || i, '[]', 'done' FROM threads, generate_series(5, 1000) i WHERE id = $1`, id)
	db.Exec(t, `INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch)
		SELECT id, 'k' || i, 'step', 1, 'done', 1, 1 FROM turns, generate_series(1, 200) i WHERE thread_id = $1 AND n > 900`, id)
	db.Exec(t, `ANALYZE`)
	read("the turns", page*page, postgres.TurnsQuery, id, 990, 0, page, "k1", page)
	read("the turns, of which no more", page, postgres.TurnsQuery, id, 990, 990, page, "k1", page)
	read("the runners", 2*page, postgres.RunnersQuery, store.RunnerGone.Microseconds(), "w1", page)
}

// The migration to version 101 builds its indexes while threads can still be read.
// It takes what shuts readers out only after that.
func TestListMigrationLetsReadersIn(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP TABLE runners`, `DROP INDEX threads_runtime`, `DROP INDEX threads_scope`, `DROP INDEX turns_status`,
		`CREATE INDEX threads_scope ON threads (scope text_pattern_ops)`, `DELETE FROM botcore_schema WHERE version > 100`} {
		db.Exec(t, q)
	}
	reader, err := db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(context.Background()) }()
	if _, err := reader.Exec(ctx, `SELECT count(*) FROM threads`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Migrate(ctx) }()
	// It waits for the reader, and has got as far as the last of the indexes.
	for began := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		var built, waits bool
		db.Row(t, []any{&built, &waits}, `SELECT coalesce(bool_or(granted AND relation = 'turns'::regclass AND mode = 'ShareLock'), false),
			coalesce(bool_or(NOT granted AND relation IN ('threads'::regclass, 'threads_scope'::regclass) AND mode = 'AccessExclusiveLock'), false) FROM pg_locks`)
		if waits {
			if !built {
				t.Error("the migration shuts readers out before it has built its indexes")
			}
			break
		}
		if time.Since(began) > 30*time.Second {
			t.Fatal("the migration doesn't wait for the reader")
		}
	}
	if err := reader.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err != nil {
		t.Error(err)
	}
}
