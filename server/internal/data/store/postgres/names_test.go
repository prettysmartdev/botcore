package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// rawThread is what an instance of any version does to create a thread.
const rawThread = `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels)
	SELECT id, id, $1, $1 || '/', $2, '{}' FROM (SELECT gen_random_uuid() AS id) s`

func tenantNames(t *testing.T, s store.Store) (out []string) {
	t.Helper()
	names, err := s.KnownNames(t.Context(), dbtest.IDs, store.NameFilter{Kind: model.NameTenant}, "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		out = append(out, n.Name)
	}
	return out
}

// The migration to version 103 misses no thread: neither one that a transaction has
// stored and not committed while it begins, nor one that comes while it waits.
func TestNamesMigrationBesideWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP FUNCTION botcore_know_thread CASCADE`, `DROP TABLE installation`, `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DELETE FROM botcore_schema WHERE version > 102`} {
		db.Exec(t, q)
	}
	writer, err := db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(context.Background()) }()
	if _, err := writer.Exec(ctx, rawThread, "in-flight", "r"); err != nil {
		t.Fatal(err)
	}
	done, late := make(chan error, 1), make(chan error, 1)
	go func() { done <- db.Migrate(ctx) }()
	waiting := func(n int) func() bool {
		return func() bool {
			var waits int
			db.Row(t, []any{&waits}, `SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = 'threads'::regclass`)
			return waits == n
		}
	}
	await.Until(t, "the migration waits for the writer", waiting(1))
	go func() {
		_, err := db.Pool().Exec(ctx, rawThread, "late", "r")
		late <- err
	}()
	await.Until(t, "a later writer waits for the migration", waiting(2))
	var n int
	if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM threads`).Scan(&n); err != nil {
		t.Errorf("nobody can read meanwhile: %v", err)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []chan error{late, done} {
		if err := <-c; err != nil {
			t.Fatal(err)
		}
	}
	if got := tenantNames(t, db.Store); !slices.Equal(got, []string{"in-flight", "late"}) {
		t.Errorf("the names are %q", got)
	}
	for _, tenant := range []string{"in-flight", "late"} {
		if got, err := db.Store.KnownNames(ctx, dbtest.IDs, store.NameFilter{Kind: model.NameRuntime, Tenant: tenant}, "", 10); err != nil || len(got) != 1 {
			t.Errorf("the runtimes of %s are %v, %v", tenant, got, err)
		}
	}
}

// A role that may write threads and nothing else, as an instance of an older version can
// have it, stores the names too. It can't make the function write anywhere else, because
// it may not use it for a trigger of its own.
func TestNamesOfARoleWithoutRights(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	role := "test_" + strings.ToLower(randomText(12))
	if _, err := db.Pool().Exec(ctx, `CREATE ROLE `+role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Pool().Exec(context.Background(), `DROP OWNED BY `+role+`; DROP ROLE `+role); err != nil {
			t.Error(err)
		}
	})
	as := func(queries ...string) error {
		return pgx.BeginFunc(ctx, db.Pool(), func(tx pgx.Tx) error {
			for _, q := range append([]string{`SET LOCAL ROLE ` + role}, queries...) {
				if _, err := tx.Exec(ctx, q); err != nil {
					return err
				}
			}
			return nil
		})
	}
	db.Exec(t, `DO $$ BEGIN EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO `+role+`', current_schema()); END $$`)
	db.Exec(t, `GRANT INSERT, SELECT ON threads TO `+role)
	if err := as(strings.NewReplacer("$1", "'theirs'", "$2", "'r'").Replace(rawThread)); err != nil {
		t.Fatal(err)
	}
	if got := tenantNames(t, db.Store); !slices.Equal(got, []string{"theirs"}) {
		t.Errorf("the names are %q", got)
	}
	err := as(`CREATE TEMP TABLE mine (tenant text, runtime text)`, `CREATE TRIGGER t AFTER INSERT ON mine FOR EACH ROW EXECUTE FUNCTION botcore_know_thread()`)
	if pg := new(pgconn.PgError); !errors.As(err, &pg) || pg.Code != "42501" {
		t.Errorf("anybody can make a trigger with the function: %v", err)
	}
}

// randomText can't be made shorter, as Postgres does with other long texts in an index.
func randomText(n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	out := make([]byte, n)
	for i := range out {
		out[i] = chars[rand.IntN(len(chars))]
	}
	return string(out)
}

// Whatever name a thread can have, however it got there, can be looked up, and lets
// others be. So known_names must take each name that the indexes on threads take.
func TestLongestNames(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	ids := dbtest.IDs
	for _, kind := range []model.NameKind{model.NameTenant, model.NameRuntime} {
		// The longest one that a thread can have at all is found without the trigger.
		insert := func(name string) error {
			tenant, runtime := "a", name
			if kind == model.NameTenant {
				tenant, runtime = name, "r"
			}
			_, err := db.Pool().Exec(ctx, rawThread, tenant, runtime)
			return err
		}
		db.Exec(t, `ALTER TABLE threads DISABLE TRIGGER threads_are_known`)
		longest, tooLong := 2000, 3000
		for longest+1 < tooLong {
			if n := (longest + tooLong) / 2; insert(randomText(n)) == nil {
				longest = n
			} else {
				tooLong = n
			}
		}
		db.Exec(t, `DELETE FROM threads`)
		db.Exec(t, `ALTER TABLE threads ENABLE TRIGGER threads_are_known`)
		if longest < 2600 {
			t.Errorf("the longest name of a %s has %d bytes; want 2600 at least", kind, longest)
		}
		name := randomText(longest)
		if err := insert(name); err != nil {
			t.Fatalf("a %s of %d bytes: %v", kind, longest, err)
		}
		// What the trigger has done is done again by a migration, for one that was missing.
		for range 2 {
			found, err := db.Store.KnownNames(ctx, dbtest.IDs, store.NameFilter{Kind: kind, IDs: []string{ids.Of(kind, name)}}, "", 10)
			if err != nil || len(found) != 1 || found[0].Name != name {
				t.Errorf("a %s of %d bytes isn't found: %d names, %v", kind, longest, len(found), err)
			}
			db.Exec(t, `DELETE FROM known_names`)
			if err := db.Migrate(ctx); err != nil {
				t.Fatalf("a migration with a %s of %d bytes: %v", kind, longest, err)
			}
		}
	}
}

// changing calls back before each commit, with the transaction.
type changing struct {
	schema.PostgresBeginner
	before func(pgx.Tx)
}

func (c changing) BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error) {
	tx, err := c.PostgresBeginner.BeginTx(ctx, o)
	return changingTx{tx, c.before}, err
}

type changingTx struct {
	pgx.Tx
	before func(pgx.Tx)
}

func (t changingTx) Commit(ctx context.Context) error {
	t.before(t.Tx)
	return t.Tx.Commit(ctx)
}

// Whoever creates a thread with a name that a migration is just storing waits for that
// transaction. So none has many names, however many are missing.
func TestMissingNamesAreStoredInParts(t *testing.T) {
	const tenants, runtimes = 2500, 2000
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels)
		SELECT id, id, 't' || i, 't' || i || '/u/', 'r' || i % $1::int, '{}' FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, $2::int) i) s`, runtimes, tenants)
	db.Exec(t, `DELETE FROM known_names`)
	db.Exec(t, `INSERT INTO known_names (kind, name) VALUES ('tenant', 't7')`) // of a time without the key
	stored := 0
	count := func(tx pgx.Tx) {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM known_names WHERE xmin = pg_current_xact_id()::xid`).Scan(&n); err != nil {
			t.Error(err)
		}
		if n > 1000 {
			t.Errorf("one transaction stores %d names", n)
		}
		stored += n
	}
	if _, err := schema.MigratePostgres(ctx, changing{db.Pool(), count}); err != nil {
		t.Fatal(err)
	}
	// A migration has no key, so it stores the names without identifiers.
	var all, bare int
	db.Row(t, []any{&all, &bare}, `SELECT count(*), count(*) FILTER (WHERE id IS NULL) FROM known_names`)
	if all != tenants+runtimes || bare != all || stored != all-1 {
		t.Errorf("%d names, %d of them without an identifier, were stored in %d writes; want %d", all, bare, stored, tenants+runtimes)
	}
}

// The runtimes of each tenant are stored in parts too when version 103 comes, and the
// migration isn't over before the last of them.
func TestRuntimesOfTenantsAreStoredInParts(t *testing.T) {
	const threads, tenants = 3500, 2000
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP FUNCTION botcore_know_thread CASCADE`, `DROP TABLE installation`, `DROP TABLE known_names`, `DROP TABLE known_runtimes`, `DELETE FROM botcore_schema WHERE version > 102`} {
		db.Exec(t, q)
	}
	db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels)
		SELECT id, id, 't' || i % $1::int, 't' || i % $1::int || '/u/', 'r' || i % 3, '{}' FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, $2::int) i) s`, tenants, threads)
	stored := 0
	count := func(tx pgx.Tx) {
		var there bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass('known_runtimes') IS NOT NULL`).Scan(&there); err != nil || !there {
			t.Error("the table comes first: ", err)
			return
		}
		var n, pairs, version int
		if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE xmin = pg_current_xact_id()::xid), count(*), (SELECT max(version) FROM botcore_schema) FROM known_runtimes`).Scan(&n, &pairs, &version); err != nil {
			t.Error(err)
		}
		if n > 1000 || version > 102 && pairs != threads {
			t.Errorf("one transaction stores %d runtimes, and there are %d at version %d", n, pairs, version)
		}
		stored += n
	}
	if _, err := schema.MigratePostgres(ctx, changing{db.Pool(), count}); err != nil {
		t.Fatal(err)
	}
	if stored != threads { // each tenant has every other one of its threads with another runtime
		t.Errorf("%d runtimes of tenants were stored; want %d", stored, threads)
	}
}

// The database can make no identifier: what did that is gone, and so is the key.
func TestNoNameIDsOfTheDatabase(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var functions, columns int
	db.Row(t, []any{&functions}, `SELECT count(*) FROM pg_proc WHERE proname = 'botcore_name_id' AND pronamespace = current_schema()::regnamespace`)
	db.Row(t, []any{&columns}, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND column_name = 'page_key'`)
	if functions != 0 || columns != 0 {
		t.Errorf("the database has %d functions that make identifiers and %d columns for a key", functions, columns)
	}
	var source string
	db.Row(t, []any{&source}, `SELECT prosrc FROM pg_proc WHERE proname = 'botcore_know_thread' AND pronamespace = current_schema()::regnamespace`)
	if strings.Contains(source, "installation") || strings.Contains(source, "key") && !strings.Contains(source, "tenant_key") {
		t.Errorf("the trigger still reads the installation:\n%s", source)
	}
}

// To make a plan takes Postgres longer than to run it for one thread. Once a connection
// has created a few threads, it makes none any more, neither for the statement nor for
// the names. This counts them, because a time says nothing on a machine with other work.
func TestThreadsAreCreatedWithoutPlans(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cfg := db.Pool().Config()
	cfg.MaxConns = 1
	plans := 0
	cfg.ConnConfig.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if strings.Contains(n.Message, "PLANNER STATISTICS") {
			plans++
		}
	}
	cfg.ConnConfig.RuntimeParams["client_min_messages"] = "log"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	defer s.Close()
	if _, err := pool.Exec(ctx, `SET log_planner_stats = on`); err != nil {
		t.Skip("only a superuser can see when Postgres makes a plan: ", err)
	}
	create := func(tenant string) {
		t.Helper()
		if _, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r"}); err != nil {
			t.Fatal(err)
		}
	}
	for range 12 { // five times it makes a plan for the values that there are
		create("known")
	}
	if plans == 0 {
		t.Fatal("Postgres doesn't tell when it makes a plan")
	}
	plans = 0
	for range 10 {
		create("known")
	}
	if plans > 0 {
		t.Errorf("Postgres made %d plans for 10 threads", plans)
	}
}

// A new name that an open transaction has too holds nobody up, and is there whichever
// of the two is rolled back.
func TestNewNameBesideAnOpenTransaction(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	open, err := db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = open.Rollback(context.Background()) }()
	if _, err := open.Exec(ctx, rawThread, "new", "r"); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := db.Store.CreateThread(short, store.NewThread{Scope: model.Scope{"new"}, Runtime: "r"}); err != nil {
		t.Fatalf("while another transaction has the same name: %v", err)
	}
	if err := open.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := tenantNames(t, db.Store); !slices.Equal(got, []string{"new"}) {
		t.Errorf("the names are %q", got)
	}
}

// Nobody ends in a deadlock over new names: neither those who create threads, in any
// order of names, nor those who migrate or look for identifiers meanwhile.
func TestNewNamesWithoutADeadlock(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var before, after int
	const deadlocks = `SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()`
	db.Row(t, []any{&before}, deadlocks)
	var wg sync.WaitGroup
	writing, stop := context.WithCancel(ctx)
	for range 12 {
		wg.Go(func() {
			for i := range 150 {
				// Few names at a time, and new ones all the time.
				tenant, runtime := fmt.Sprint(i/3, "-", rand.IntN(3)), fmt.Sprint(i/3, "-", rand.IntN(3))
				if _, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: runtime}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	var others sync.WaitGroup
	for _, do := range []func() error{
		func() error { return db.Migrate(ctx) },
		func() error { return db.Migrate(ctx) },
		func() error {
			_, err := db.Store.KnownNames(ctx, dbtest.IDs, store.NameFilter{Kind: model.NameTenant, IDs: []string{"t_"}}, "", 1)
			return err
		},
		func() error {
			_, err := db.Store.KnownNames(ctx, dbtest.IDs, store.NameFilter{Kind: model.NameTenant, IDs: []string{"t_"}}, "", 1)
			return err
		},
	} {
		others.Go(func() {
			for writing.Err() == nil {
				if err := do(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	stop()
	others.Wait()
	time.Sleep(1100 * time.Millisecond) // Postgres counts with a delay
	if db.Row(t, []any{&after}, deadlocks); after != before {
		t.Errorf("there were %d deadlocks", after-before)
	}
}

// With many names that have no identifier yet, each time that some get theirs reads only
// those, in the order of an index, and doesn't sort all that are left.
func TestMissingIDsPlan(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `INSERT INTO known_names (kind, name) SELECT 'tenant', 'customer-' || gen_random_uuid() FROM generate_series(1, 20000)`)
	db.Exec(t, `ANALYZE known_names`)
	rows, err := db.Pool().Query(t.Context(), `EXPLAIN SELECT name FROM known_names WHERE kind = 'tenant' AND id IS NULL AND name > 'customer-5' ORDER BY name LIMIT 1000 FOR UPDATE`)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if plan := strings.Join(lines, "\n"); !strings.Contains(plan, "known_names_unnamed") || strings.Contains(plan, "Sort") {
		t.Errorf("the plan is\n%s", plan)
	}
	last := "customer-zzz" // stored after the others, and found with the first look
	db.Exec(t, `INSERT INTO known_names (kind, name) VALUES ('tenant', $1)`, last)
	got, err := db.Store.KnownNames(t.Context(), dbtest.IDs, store.NameFilter{Kind: model.NameTenant, IDs: []string{dbtest.IDs.Tenant(last)}}, "", 10)
	if err != nil || len(got) != 1 || got[0].Name != last {
		t.Errorf("it is found as %v, %v", got, err)
	}
	var left int
	if db.Row(t, []any{&left}, `SELECT count(*) FROM known_names WHERE id IS NULL`); left != 0 {
		t.Errorf("%d names have no identifier", left)
	}
}
