package schema_test

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	next       = schema.Version + 1
	addsColumn = `ALTER TABLE turns ADD COLUMN later integer NOT NULL DEFAULT 7;`
	addsTable  = `CREATE TABLE later (id integer PRIMARY KEY); INSERT INTO later SELECT n FROM turns;`
)

// migrated is the result of a migration to the tables of a later botcore, over a
// connection of its own as each instance has it.
func migrated(t *testing.T, db *dbtest.DB, l schema.Later, onlyNew bool) ([]int, error) {
	t.Helper()
	if db.Pool() != nil {
		return l.Postgres(t.Context(), db.Pool(), onlyNew)
	}
	file, err := sql.Open("sqlite", "file:"+strings.TrimPrefix(db.URL, "sqlite:")+"?_txlock=immediate&_pragma=busy_timeout(10000)")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return l.SQLite(t.Context(), file, onlyNew)
}

// onBoth runs a test on a database with the tables of this botcore and a turn in them, for
// SQLite and for Postgres if there is one.
func onBoth(t *testing.T, test func(t *testing.T, db *dbtest.DB)) {
	for what, open := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		t.Run(what, func(t *testing.T) { test(t, inUse(t, open)) })
	}
}

func inUse(t *testing.T, open func(testing.TB) *dbtest.DB) *dbtest.DB {
	t.Helper()
	db := open(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	th, err := db.Store.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	now := "1"
	if db.Pool() != nil {
		now = "clock_timestamp()"
	}
	db.Exec(t, `INSERT INTO turns (id, thread_id, tenant, root_id, n, input, created_at) SELECT id, id, tenant, root_id, 1, '[]', `+now+` FROM threads`)
	if _, err := db.Store.Peek(t.Context(), th.ID); err != nil {
		t.Fatal(err)
	}
	return db
}

// versions are those that the database says it has had.
func versions(t *testing.T, db *dbtest.DB) (out []int) {
	t.Helper()
	var n int
	db.Row(t, []any{&n}, `SELECT count(*) FROM botcore_schema`)
	for i := range n {
		var v int
		db.Row(t, []any{&v}, fmt.Sprintf(`SELECT version FROM botcore_schema ORDER BY version LIMIT 1 OFFSET %d`, i))
		out = append(out, v)
	}
	return out
}

// A database with data gets the versions after its own, and keeps what it has. This
// botcore then refuses it.
func TestNextVersions(t *testing.T) {
	onBoth(t, func(t *testing.T, db *dbtest.DB) {
		before := versions(t, db)
		later := schema.NewLater(addsColumn, addsTable)
		var older *model.SchemaError
		if did, err := migrated(t, db, later, true); !errors.As(err, &older) || older.Found != schema.Version || len(did) != 0 {
			t.Errorf("if only a new database may be migrated, it applied %v, %v", did, err)
		}
		if got := versions(t, db); !slices.Equal(got, before) {
			t.Errorf("after that it has the versions %v", got)
		}
		for _, want := range [][]int{{next, next + 1}, nil} {
			if did, err := migrated(t, db, later, false); err != nil || !slices.Equal(did, want) {
				t.Errorf("it applied %v, %v; want %v", did, err, want)
			}
		}
		if got, want := versions(t, db), append(before, next, next+1); !slices.Equal(got, want) {
			t.Errorf("it has the versions %v; want %v", got, want)
		}
		var column, row int
		db.Row(t, []any{&column, &row}, `SELECT turns.later, l.id FROM threads JOIN turns ON turns.thread_id = threads.id JOIN later l ON l.id = turns.n`)
		if column != 7 || row != 1 {
			t.Errorf("the turn has %d in the new column and %d in the new table", column, row)
		}
		for what, err := range map[string]error{"Check": db.Check(t.Context()), "Migrate": db.Migrate(t.Context())} {
			if !errors.Is(err, model.ErrSchemaTooNew) {
				t.Errorf("%s of this botcore: %v; want ErrSchemaTooNew", what, err)
			}
		}
	})
}

// A version that fails leaves nothing of itself. On Postgres, those before it stay, and
// the next try goes on from there.
func TestVersionThatFails(t *testing.T) {
	onBoth(t, func(t *testing.T, db *dbtest.DB) {
		var reached []int
		if db.Pool() != nil {
			reached = []int{next}
		}
		before := versions(t, db)
		for range 2 {
			did, err := migrated(t, db, schema.NewLater(addsColumn, addsTable+`INSERT INTO later SELECT n FROM turns;`), false)
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("migration %d", next+1)) || !slices.Equal(did, reached) {
				t.Errorf("it applied %v, %v; want %v, and an error that names version %d", did, err, reached, next+1)
			}
			before, reached = append(before, reached...), nil
			if got := versions(t, db); !slices.Equal(got, before) {
				t.Errorf("it has the versions %v; want %v", got, before)
			}
		}
		if _, err := migrated(t, db, schema.NewLater(addsColumn, addsTable), false); err != nil {
			t.Error(err)
		}
		if got := versions(t, db); got[len(got)-1] != next+1 {
			t.Errorf("in the end it has the versions %v", got)
		}
	})
}

// An empty database gets everything or nothing.
func TestNewDatabaseThatFails(t *testing.T) {
	for what, open := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		t.Run(what, func(t *testing.T) {
			db := open(t)
			if did, err := migrated(t, db, schema.NewLater(addsColumn, `nonsense`), false); err == nil || len(did) != 0 {
				t.Errorf("it applied %v, %v", did, err)
			}
			count := `SELECT count(*) FROM sqlite_schema`
			if db.Pool() != nil {
				count = `SELECT (SELECT count(*) FROM pg_class WHERE relnamespace = current_schema()::regnamespace) + (SELECT count(*) FROM pg_proc WHERE pronamespace = current_schema()::regnamespace)`
			}
			var n int
			if db.Row(t, []any{&n}, count); n != 0 {
				t.Errorf("it left %d things", n)
			}
			if did, err := migrated(t, db, schema.NewLater(addsColumn), true); err != nil || did[len(did)-1] != next {
				t.Errorf("after that it applied %v, %v", did, err)
			}
		})
	}
}

// Whoever has an old layout is told to drop the tables and migrate. That leaves the
// functions of Postgres, which are not in the way.
func TestTablesAreDropped(t *testing.T) {
	db := inUse(t, dbtest.Postgres)
	db.Exec(t, `DO $$ BEGIN EXECUTE (SELECT 'DROP TABLE ' || string_agg(oid::regclass::text, ', ') FROM pg_class WHERE relkind = 'r' AND relnamespace = current_schema()::regnamespace); END $$`)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Store.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"}); err != nil {
		t.Error(err)
	}
}

// All of several that migrate at once succeed, and each version is applied by one of them,
// in a database with data and in an empty one.
func TestMigrationsAtOnce(t *testing.T) {
	for what, open := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		for _, empty := range []bool{false, true} {
			for round := range 5 {
				// Each round has a test of its own, so that its database and the
				// connections to it go when it ends.
				t.Run(fmt.Sprintf("%s, empty %v, round %d", what, empty, round), func(t *testing.T) {
					var db *dbtest.DB
					var want []int
					if empty {
						db = open(t)
					} else {
						db = inUse(t, open)
						want = versions(t, db)
					}
					had := len(want)
					for v := model.FirstSchemaVersion + had; v <= next+1; v++ {
						want = append(want, v)
					}
					later := schema.NewLater(addsColumn, addsTable)
					var mu sync.Mutex
					var applied []int
					var all sync.WaitGroup
					begin := make(chan struct{})
					for range 4 {
						all.Go(func() {
							<-begin
							did, err := migrated(t, db, later, false)
							if err != nil {
								t.Error(err)
							}
							mu.Lock()
							defer mu.Unlock()
							applied = append(applied, did...)
						})
					}
					close(begin)
					all.Wait()
					slices.Sort(applied)
					if !slices.Equal(applied, want[had:]) {
						t.Errorf("they applied %v; want %v", applied, want[had:])
					}
					if got := versions(t, db); !slices.Equal(got, want) {
						t.Errorf("the database has the versions %v; want %v", got, want)
					}
				})
			}
		}
	}
}
