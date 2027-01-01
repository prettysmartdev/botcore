package schema_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
)

// at brings an empty database to a version that is older than this build, with threads
// in it.
func at(t *testing.T, db *dbtest.DB, version int) {
	t.Helper()
	database, column, now := "sqlite", "INTEGER NOT NULL", "1"
	if db.Pool() != nil {
		database, column, now = "postgres", "timestamptz NOT NULL DEFAULT clock_timestamp()", "clock_timestamp()"
	}
	migrations, err := schema.Applied(database, version)
	if err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `CREATE TABLE botcore_schema (version INTEGER PRIMARY KEY, applied_at `+column+`)`)
	for i, m := range migrations {
		db.Exec(t, m)
		db.Exec(t, fmt.Sprintf(`INSERT INTO botcore_schema VALUES (%d, %s)`, schema.First+i, now))
	}
	for i := range 3 {
		id := fmt.Sprintf("'00000000-0000-0000-0000-00000000000%d'", i)
		db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, created_at) VALUES (%[1]s, %[1]s, 't%[2]d', 't%[2]d/', 'r', '{}', %[3]s)`, id, i, now))
	}
}

// has are the tables, columns, indexes, functions and triggers that there are, and the
// names.
func has(t *testing.T, db *dbtest.DB) (out []string) {
	t.Helper()
	list := func(query string) {
		var all string
		db.Row(t, []any{&all}, query)
		out = append(out, strings.Split(all, "\n")...)
	}
	if db.Pool() == nil {
		list(`SELECT group_concat(type || ' ' || name, char(10)) FROM sqlite_schema`)
		list(`SELECT group_concat(kind || ' ' || name || ' ' || (id IS NOT NULL), char(10)) FROM known_names`)
		list(`SELECT group_concat('of ' || tenant || ' ' || runtime, char(10)) FROM known_runtimes`)
	} else {
		const here = `current_schema()::regnamespace`
		list(`SELECT string_agg(table_name || ' ' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(column_default, ''), E'\n') FROM information_schema.columns WHERE table_schema = current_schema()`)
		list(`SELECT string_agg(replace(indexdef, current_schema() || '.', ''), E'\n') FROM pg_indexes WHERE schemaname = current_schema()`)
		list(`SELECT string_agg('function ' || oid::regprocedure::text, E'\n') FROM pg_proc WHERE pronamespace = ` + here)
		list(`SELECT string_agg('trigger ' || tgname || ' ' || tgrelid::regclass::text, E'\n') FROM pg_trigger WHERE NOT tgisinternal AND tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace = ` + here + `)`)
		list(`SELECT string_agg(kind || ' ' || name || ' ' || (id IS NOT NULL), E'\n') FROM known_names`)
		list(`SELECT string_agg('of ' || tenant_key || ' ' || runtime, E'\n') FROM known_runtimes`)
	}
	for i, s := range out {
		// Each installation has a key of its own.
		if strings.HasPrefix(s, "tenant ") || strings.HasPrefix(s, "runtime ") {
			out[i] = strings.Join(strings.Fields(s)[:2], " ")
		}
	}
	slices.Sort(out)
	return out
}

// right checks that a database is as one that was at this version from the start.
func right(t *testing.T, db, fresh *dbtest.DB) {
	t.Helper()
	if err := db.Check(t.Context()); err != nil {
		t.Error(err)
	}
	var names int
	if db.Row(t, []any{&names}, `SELECT count(*) FROM known_names WHERE id IS NOT NULL`); names != 0 {
		t.Errorf("%d names have identifiers, which a migration can't make; want 0", names)
	}
	if db.Row(t, []any{&names}, `SELECT count(*) FROM known_runtimes`); names != 3 {
		t.Errorf("%d tenants have a runtime; want 3", names)
	}
	if got, want := has(t, db), has(t, fresh); !slices.Equal(got, want) {
		t.Errorf("it has\n%s\nand one that was at this version from the start\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// fresh is a database that never had another version, with the same threads.
func fresh(t *testing.T, open func(testing.TB) *dbtest.DB) *dbtest.DB {
	t.Helper()
	db := open(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	now := "1"
	if db.Pool() != nil {
		now = "clock_timestamp()"
	}
	for i := range 3 {
		db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, created_at)
			VALUES ('00000000-0000-0000-0000-00000000000%[1]d', '00000000-0000-0000-0000-00000000000%[1]d', 't%[1]d', 't%[1]d/', 'r', '{}', %[2]s)`, i, now))
	}
	if err := db.Migrate(t.Context()); err != nil { // the identifiers, on SQLite
		t.Fatal(err)
	}
	return db
}

// tally counts the transactions, and calls before with the number of each before it begins.
type tally struct {
	schema.PostgresBeginner
	n      *int
	before func(n int)
}

func (c tally) BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error) {
	*c.n++
	c.before(*c.n)
	return c.PostgresBeginner.BeginTx(ctx, o)
}

// A migration goes through the threads once, also if another one finishes everything
// meanwhile.
func TestMigrationWalksOnce(t *testing.T) {
	migrate := func(meanwhile func(db *dbtest.DB)) (transactions int) {
		db := dbtest.Postgres(t)
		at(t, db, 102)
		db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels) SELECT id, id, 't0', 't0/', 'r', '{}'
			FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, 5000)) new`)
		if _, err := schema.MigratePostgres(t.Context(), tally{db.Pool(), &transactions, func(n int) {
			if n == 3 { // the first part of the migration is done, and one part of the walk
				meanwhile(db)
			}
		}}); err != nil {
			t.Fatal(err)
		}
		return transactions
	}
	alone := migrate(func(*dbtest.DB) {})
	overtaken := migrate(func(db *dbtest.DB) {
		if err := db.Migrate(t.Context()); err != nil {
			t.Error(err)
		}
	})
	// The other one has done what comes after the walk.
	if overtaken >= alone {
		t.Errorf("%d transactions if another one is faster, and %d alone; want less", overtaken, alone)
	}
}

// spread puts the threads of at into three parts of the walk through all threads, with
// others between them.
func spread(t *testing.T, db *dbtest.DB) {
	t.Helper()
	db.Exec(t, `UPDATE threads SET id = 'ffffffff-ffff-ffff-ffff-ffffffffffff', root_id = 'ffffffff-ffff-ffff-ffff-ffffffffffff' WHERE tenant = 't2'`)
	db.Exec(t, `UPDATE threads SET id = '00000000-0000-0000-0001-000000001250', root_id = '00000000-0000-0000-0001-000000001250' WHERE tenant = 't1'`)
	db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime, labels) SELECT id, id, 't0', 't0/', 'r', '{}'
		FROM (SELECT ('00000000-0000-0000-0001-' || lpad(n::text, 12, '0'))::uuid AS id FROM generate_series(1, 2500) n WHERE n <> 1250) new`)
}

var errStopped = errors.New("stopped")

// stopping lets so many transactions through, and no more.
type stopping struct {
	schema.PostgresBeginner
	left *int
}

func (s stopping) BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error) {
	if *s.left == 0 {
		return nil, errStopped
	}
	*s.left--
	return s.PostgresBeginner.BeginTx(ctx, o)
}

// From each older version, a migration that stops after any of its transactions is
// finished by the next one, and so is one that is stopped again and again. The walk through
// the threads takes several transactions, and each has a tenant that no other one has.
func TestMigrationStopsAnywhere(t *testing.T) {
	want := fresh(t, func(t testing.TB) *dbtest.DB { return dbtest.Postgres(t) })
	for version := schema.First; version < schema.Version; version++ {
		for after, over := 1, false; !over; after++ {
			t.Run(fmt.Sprintf("from %d after %d", version, after), func(t *testing.T) {
				db := dbtest.Postgres(t)
				at(t, db, version)
				spread(t, db)
				left := after
				_, err := schema.MigratePostgres(t.Context(), stopping{db.Pool(), &left})
				if over = err == nil; !over && !errors.Is(err, errStopped) {
					t.Fatal(err)
				}
				if err := db.Migrate(t.Context()); err != nil {
					t.Fatalf("the next one: %v", err)
				}
				right(t, db, want)
			})
			if t.Failed() {
				return
			}
		}
		t.Run(fmt.Sprintf("from %d after each", version), func(t *testing.T) {
			db := dbtest.Postgres(t)
			at(t, db, version)
			spread(t, db)
			for after := 1; ; after++ {
				left := after
				if _, err := schema.MigratePostgres(t.Context(), stopping{db.Pool(), &left}); err == nil {
					break
				} else if !errors.Is(err, errStopped) {
					t.Fatal(err)
				}
			}
			right(t, db, want)
		})
	}
}

// From each older version, all of several that migrate at once succeed, and each
// version is applied by one of them.
func TestMigrationsAtOnce(t *testing.T) {
	for what, open := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		t.Run(what, func(t *testing.T) {
			want := fresh(t, open)
			for version := schema.First; version < schema.Version; version++ {
				for round := range 5 {
					// Each round has a test of its own, so that its database and the
					// connections to it go when it ends. All of them together were
					// close to what Postgres allows.
					t.Run(fmt.Sprintf("from %d, round %d", version, round), func(t *testing.T) {
						db := open(t)
						at(t, db, version)
						var mu sync.Mutex
						var applied []int
						var all sync.WaitGroup
						begin := make(chan struct{})
						for range 3 {
							migrate := func() ([]int, error) { return schema.MigratePostgres(t.Context(), db.Pool()) }
							if db.Pool() == nil {
								file, err := sql.Open("sqlite", "file:"+strings.TrimPrefix(db.URL, "sqlite:")+"?_txlock=immediate&_pragma=busy_timeout(10000)")
								if err != nil {
									t.Fatal(err)
								}
								defer file.Close()
								migrate = func() ([]int, error) { return schema.MigrateSQLite(t.Context(), file) }
							}
							all.Go(func() {
								<-begin
								did, err := migrate()
								if err != nil {
									t.Errorf("from %d in round %d: %v", version, round, err)
								}
								mu.Lock()
								defer mu.Unlock()
								applied = append(applied, did...)
							})
						}
						close(begin)
						all.Wait()
						slices.Sort(applied)
						var versions []int
						for v := version + 1; v <= schema.Version; v++ {
							versions = append(versions, v)
						}
						if !slices.Equal(applied, versions) {
							t.Errorf("from %d they applied %v; want %v", version, applied, versions)
						}
						right(t, db, want)
					})
				}
			}
		})
	}
}
