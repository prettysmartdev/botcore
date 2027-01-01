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

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// rawThread creates a thread without the help of a store.
const rawThread = `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels)
	SELECT id, id, $1, $1 || '/', $2, '{}' FROM (SELECT gen_random_uuid() AS id) s`

func tenantNames(t *testing.T, s store.Store) (out []string) {
	t.Helper()
	names, err := s.KnownNames(t.Context(), store.NameFilter{Kind: model.NameTenant}, "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		out = append(out, n.Name)
	}
	return out
}

// A role that may write threads and nothing else stores the names too. It can't make the function write anywhere else, because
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
		// A name that was lost is stored again with the next thread.
		for range 2 {
			found, err := db.Store.KnownNames(ctx, store.NameFilter{Kind: kind, IDs: []string{db.NameID(t, kind, name)}}, "", 10)
			if err != nil || len(found) != 1 || found[0].Name != name {
				t.Errorf("a %s of %d bytes isn't found: %d names, %v", kind, longest, len(found), err)
			}
			db.Exec(t, `DELETE FROM known_names`)
			if err := insert(name); err != nil {
				t.Fatalf("another thread with a %s of %d bytes: %v", kind, longest, err)
			}
		}
	}
}

// To make a plan takes Postgres longer than to run it for one thread. Once a connection
// has created a few threads, it makes none any more, neither for the statement nor for
// the names. This counts them, because a time says nothing on a machine with other work.
func TestThreadsAreCreatedWithoutPlans(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	// Schema creation in any other package invalidates cached search paths in
	// its database. Measure in a database of our own, not just another schema.
	name := "plans_" + strings.ToLower(randomText(12))
	if _, err := db.Pool().Exec(ctx, `CREATE DATABASE `+name); err != nil {
		t.Fatal("create a private planner database: ", err)
	}
	t.Cleanup(func() {
		if _, err := db.Pool().Exec(context.Background(), `DROP DATABASE `+name); err != nil {
			t.Error("drop the private planner database: ", err)
		}
	})
	cfg := db.Pool().Config()
	cfg.ConnConfig.Database = name
	cfg.ConnConfig.RuntimeParams["search_path"] = "public"
	cfg.MaxConns = 1
	plans := 0
	var planned []string
	cfg.ConnConfig.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		if strings.Contains(n.Message, "PLANNER STATISTICS") {
			plans++
			planned = append(planned, n.Where)
		}
	}
	cfg.ConnConfig.RuntimeParams["client_min_messages"] = "log"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := schema.MigratePostgres(ctx, pool); err != nil {
		t.Fatal(err)
	}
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
	// Other packages create and drop their private schemas while this runs.
	// That invalidates cached search paths throughout their database.
	noise := "plans_" + strings.ToLower(randomText(12))
	db.Exec(t, `CREATE SCHEMA `+noise+`; DROP SCHEMA `+noise)
	plans = 0
	planned = nil
	for range 10 {
		create("known")
	}
	if plans > 0 {
		t.Errorf("Postgres made %d plans for 10 threads; planner contexts: %q", plans, planned)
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
// order of names, nor those who look for identifiers meanwhile.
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
		func() error {
			_, err := db.Store.NameIDs(ctx, model.NameRuntime, []string{fmt.Sprint(rand.IntN(50), "-1"), fmt.Sprint(rand.IntN(50), "-2")}, true)
			return err
		},
		func() error {
			_, err := db.Store.KnownNames(ctx, store.NameFilter{Kind: model.NameTenant, IDs: []string{"t_"}}, "", 1)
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
