package postgres_test

import (
	"fmt"
	"strings"
	"testing"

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
		want := `"known_names_pkey"`
		if len(f.IDs) > 0 {
			want = `"known_names_id"`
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
