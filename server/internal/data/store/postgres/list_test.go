package postgres_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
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
		for _, table := range []string{"threads", "turns", "steps", "signals", "events", "runners", "known_names"} {
			if n := plan[0].Plan.read(table); n > most {
				t.Errorf("%s reads %v rows of %s; want %v at most:\n%s", what, n, table, most, query)
			}
		}
	}
	explain := func(query string, args ...any) (plan string) {
		db.Row(t, []any{&plan}, `EXPLAIN (FORMAT JSON) `+query, args...)
		return plan
	}
	var id, scope string
	db.Row(t, []any{&id, &scope}, `SELECT id::text, scope FROM threads WHERE tenant = 't1' ORDER BY id LIMIT 1 OFFSET 3`)
	narrow := model.ParseScope(scope)
	for _, tc := range []struct {
		f    model.ThreadFilter
		most float64
	}{
		{model.ThreadFilter{}, page},
		{model.ThreadFilter{Status: model.ThreadIdle}, page},
		{model.ThreadFilter{IDPrefix: id[:4], Under: model.Scope{"t1"}}, page},
		{model.ThreadFilter{Under: model.Scope{"t1"}}, page},
		{model.ThreadFilter{Under: narrow, Runtime: "r1"}, page},
		{model.ThreadFilter{Runtime: "r1"}, page},
		{model.ThreadFilter{Status: model.ThreadQueued}, page},
		{model.ThreadFilter{Status: model.ThreadQueued, Under: model.Scope{"t1"}}, page},
		// The threads outside of the scope count too.
		{model.ThreadFilter{Status: model.ThreadQueued, Under: narrow}, page},
		{model.ThreadFilter{IDPrefix: "0000", Under: narrow}, page},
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
	read("the turns", page*page, postgres.TurnsQuery, id, 990, 0, page, "k1", page, store.KeyBytes)
	read("the turns, of which no more", page, postgres.TurnsQuery, id, 990, 990, page, "k1", page, store.KeyBytes)
	db.Exec(t, `INSERT INTO known_names (kind, name, id) SELECT k, k || i, left(k, 1) || '_' || i FROM generate_series(1, 5000) i, (VALUES ('tenant'), ('runtime')) kinds (k)`)
	db.Exec(t, `VACUUM ANALYZE known_names`)
	for _, f := range []store.NameFilter{{}, {Name: "tenant77"}, {IDs: []string{"t_7", "t_77", "t_777", "r_7"}}} {
		f.Kind = model.NameTenant
		query, args := postgres.NamesQuery(f, "tenant5", page)
		read(fmt.Sprintf("the names of %+v", f), page, query, args...)
		want := `"Index Only Scan"`
		if len(f.IDs) > 0 {
			want = `"known_names_id"` // which doesn't have the name
		}
		if !strings.Contains(explain(query, args...), want) {
			t.Errorf("the plan for the names of %+v has no %s:\n%s", f, want, explain(query, args...))
		}
	}
	db.Exec(t, `INSERT INTO known_runtimes SELECT encode(substr(sha256(convert_to('tenant' || t, 'UTF8')), 1, 16), 'hex')::uuid, 'runtime' || i FROM generate_series(1, 20) t, generate_series(1, 1000) i`)
	db.Exec(t, `VACUUM ANALYZE known_runtimes`)
	for _, f := range []store.NameFilter{{}, {IDs: []string{"r_7", "r_77", "r_777", "t_7"}}} {
		f.Kind, f.Tenant = model.NameRuntime, "tenant7"
		query, args := postgres.NamesQuery(f, "runtime5", page)
		read(fmt.Sprintf("the names of %+v", f), page, query, args...)
		if got := explain(query, args...); !strings.Contains(got, `"known_runtimes_pkey"`) || len(f.IDs) > 0 && !strings.Contains(got, `"known_names_id"`) {
			t.Errorf("the plan for the names of %+v is\n%s", f, got)
		}
	}
	read("the runners", 2*page, postgres.RunnersQuery, store.RunnerGone.Microseconds(), "w1", page)
}

// The migration to version 101 lets readers in while it works, and gets done beside
// somebody who has read or locked a thread and writes it later. It only waits for
// that one, however it began.
func TestListMigrationBesideWriters(t *testing.T) {
	for what, begins := range map[string]struct {
		query string
		waits string // the version to be seen while the migration waits for it
	}{
		"has read a thread":   {`SELECT count(*) FROM threads`, strconv.Itoa(schema.Version)},
		"has locked a thread": {`SELECT id FROM threads FOR UPDATE`, "100"},
	} {
		t.Run(what, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			db := dbtest.Postgres(t)
			if err := db.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{`DROP FUNCTION botcore_know_thread CASCADE`, `DROP TABLE IF EXISTS installation`, `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DROP TABLE runners`, `DROP TABLE IF EXISTS installation`, `DROP INDEX threads_runtime`, `DROP INDEX threads_scope`, `DROP INDEX turns_status`,
				`CREATE INDEX threads_scope ON threads (scope text_pattern_ops)`, `ALTER TABLE inbox DROP COLUMN trace_context`,
				`ALTER TABLE turns DROP COLUMN trace_context`, `ALTER TABLE signals DROP COLUMN trace_context`, `DELETE FROM botcore_schema WHERE version > 100`,
				`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels) SELECT id, id, 'a', 'a/', 'r', '{}' FROM (SELECT gen_random_uuid() AS id) s`} {
				db.Exec(t, q)
			}
			writer, err := db.Pool().Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = writer.Rollback(context.Background()) }()
			if _, err := writer.Exec(ctx, begins.query); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- db.Migrate(ctx) }()
			await.Until(t, "the migration to wait for it", func() (waits bool) {
				db.Row(t, []any{&waits}, `SELECT coalesce(bool_or(NOT granted AND relation = 'threads'::regclass), false) FROM pg_locks`)
				return waits
			})
			var version string
			db.Row(t, []any{&version}, `SELECT max(version)::text FROM botcore_schema`)
			if version != begins.waits {
				t.Errorf("while it waits, the version is %s; want %s", version, begins.waits)
			}
			// The one that it waits for isn't stopped by it.
			for _, q := range []string{`UPDATE threads SET runtime = 'other'`, `INSERT INTO turns (thread_id, tenant, root_id, n, key, input, status)
				SELECT id, tenant, root_id, 1, 'k', '[]', 'queued' FROM threads`} {
				if _, err := writer.Exec(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := db.Check(ctx); err != nil {
				t.Error(err)
			}
			// The old index is gone. One that a migration left goes with the next.
			for range 2 {
				var indexes []string
				db.Row(t, []any{&indexes}, `SELECT array_agg(indexrelid::regclass::text ORDER BY 1) FROM pg_index WHERE indrelid = 'threads'::regclass AND indexrelid::regclass::text LIKE 'threads_scope%'`)
				if fmt.Sprint(indexes) != "[threads_scope]" {
					t.Errorf("there are the indexes %v", indexes)
				}
				db.Exec(t, `CREATE INDEX threads_scope_old ON threads (scope)`)
				if err := db.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Between its first lock and its last statement, the migration to version 101 stops
// those who write and nobody who reads.
func TestListMigrationLetsReadersIn(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP FUNCTION botcore_know_thread CASCADE`, `DROP TABLE IF EXISTS installation`, `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DROP TABLE runners`, `DROP TABLE IF EXISTS installation`, `DROP INDEX threads_runtime`, `DROP INDEX threads_scope`, `DROP INDEX turns_status`,
		`CREATE INDEX threads_scope ON threads (scope text_pattern_ops)`, `ALTER TABLE inbox DROP COLUMN trace_context`,
		`ALTER TABLE turns DROP COLUMN trace_context`, `ALTER TABLE signals DROP COLUMN trace_context`, `DELETE FROM botcore_schema WHERE version > 100`} {
		db.Exec(t, q)
	}
	// It gets as far as its last index, and waits there for this one.
	other, err := db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback(context.Background()) }()
	if _, err := other.Exec(ctx, `LOCK TABLE botcore_schema IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- db.Migrate(ctx) }()
	await.Until(t, "the migration to get to its end", func() (waits bool) {
		db.Row(t, []any{&waits}, `SELECT coalesce(bool_or(NOT granted AND relation = 'botcore_schema'::regclass), false) FROM pg_locks`)
		return waits
	})
	var modes []string
	db.Row(t, []any{&modes}, `SELECT array_agg(DISTINCT mode) FROM pg_locks WHERE relation IN ('threads'::regclass, 'turns'::regclass) AND mode = 'AccessExclusiveLock'`)
	if len(modes) > 0 {
		t.Errorf("it has %v", modes)
	}
	reading, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var n int
	if err := db.Pool().QueryRow(reading, `SELECT count(*) FROM threads JOIN turns ON turns.thread_id = threads.id`).Scan(&n); err != nil {
		t.Errorf("nobody can read: %v", err)
	}
	if err := other.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err != nil {
		t.Error(err)
	}
}

// The database sends about as many bytes of keys as a page can have, and not all
// that a hundred turns have.
func TestTurnsSendsWhatFits(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels) SELECT id, id, 'a', 'a/', 'r', '{}' FROM (SELECT gen_random_uuid() AS id) s`)
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, key, input, status)
		SELECT id, tenant, root_id, i, 'k' || i, '[]', 'done' FROM threads, generate_series(1, 20) i`)
	db.Exec(t, `INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch)
		SELECT id, lpad(i::text, 2600, 'k'), 'step', 1, 'done', 1, 1 FROM turns, generate_series(1, 101) i`)
	var id string
	db.Row(t, []any{&id}, `SELECT id::text FROM threads`)
	rows, err := db.Pool().Query(ctx, postgres.TurnsQuery, id, 100, 0, 101, "", 101, store.KeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	sent, n := 0, 0
	for rows.Next() {
		for _, v := range rows.RawValues() {
			sent += len(v)
		}
		n++
	}
	if err := rows.Err(); err != nil || n != 20*101 || sent < store.KeyBytes || sent > store.KeyBytes+n*150 {
		t.Errorf("%d rows have %d bytes, %v", n, sent, err)
	}
}

// The migration to version 102 needs each table for itself, one after the other. It
// has nothing else locked while it waits, so whoever has one table and wants another
// goes on. If it is broken off half way, the next one does the rest, and makes the key
// of page tokens, which early databases at version 101 don't have.
func TestTraceMigrationBesideWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`ALTER TABLE inbox DROP COLUMN trace_context`, `ALTER TABLE turns DROP COLUMN trace_context`,
		`ALTER TABLE signals DROP COLUMN trace_context`, `DROP TABLE IF EXISTS installation`, `DROP FUNCTION botcore_know_thread CASCADE`, `DROP TABLE IF EXISTS installation`, `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DELETE FROM botcore_schema WHERE version > 101`} {
		db.Exec(t, q)
	}
	// What each pair of tables gets from botcore, in either order.
	tables := []string{"inbox", "turns", "signals"}
	for i, table := range tables {
		writer, err := db.Pool().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Exec(ctx, `UPDATE `+table+` SET thread_id = thread_id`); err != nil {
			t.Fatal(err)
		}
		migrating, breakOff := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- db.Migrate(migrating) }()
		await.Until(t, "it waits for "+table, func() (waits bool) {
			db.Row(t, []any{&waits}, `SELECT coalesce(bool_or(NOT granted AND relation = $1::text::regclass), false) FROM pg_locks`, table)
			return waits
		})
		var version, added int
		db.Row(t, []any{&version, &added}, `SELECT max(version), (SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND column_name = 'trace_context') FROM botcore_schema`)
		if version != 101 || added != i {
			t.Errorf("while it waits for %s, the version is %d and %d tables have the column", table, version, added)
		}
		for _, other := range tables {
			if _, err := writer.Exec(ctx, `UPDATE `+other+` SET thread_id = thread_id`); err != nil {
				t.Errorf("whoever has %s can't have %s: %v", table, other, err)
			}
		}
		breakOff()
		if err := <-done; err == nil {
			t.Error("the migration was broken off, and there is no error")
		}
		if err := writer.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	applied, err := schema.MigratePostgres(ctx, db.Pool())
	if err != nil || len(applied) != schema.Version-101 {
		t.Errorf("the next one applied %v, %v", applied, err)
	}
	var keys int
	if db.Row(t, []any{&keys}, `SELECT count(*) FROM installation`); keys != 0 {
		t.Errorf("a migration, which has no key, left %d check values", keys)
	}
	if err := db.Check(ctx); err != nil {
		t.Error(err)
	}
}
