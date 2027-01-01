package storetest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func testMigrate(t *testing.T, db *dbtest.DB) {
	ctx := t.Context()
	refused := func(what string, err error, found int) {
		t.Helper()
		var wrong *model.SchemaError
		if !errors.As(err, &wrong) || wrong.Found != found {
			t.Fatalf("%s: %v; want a SchemaError for version %d", what, err, found)
		}
		for _, v := range []int{found, schema.Version} {
			if !strings.Contains(err.Error(), fmt.Sprintf("version %d", v)) {
				t.Errorf("%s: %q doesn't name version %d", what, err, v)
			}
		}
	}
	refused("Check on an empty database", db.Check(ctx), 0)

	// Several instances start at once.
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			if err := db.Migrate(ctx); err != nil {
				t.Errorf("Migrate: %v", err)
			}
		})
	}
	wg.Wait()
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}

	// Again, with data in place: nothing changes.
	th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Store.Peek(ctx, th.ID); err != nil {
		t.Fatal(err)
	}

	// A newer database is refused by both, and left alone.
	const newer = schema.Version + 1
	db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) SELECT version + 1, applied_at FROM botcore_schema WHERE version = $1`, schema.Version)
	refused("Check on a newer database", db.Check(ctx), newer)
	refused("Migrate on a newer database", db.Migrate(ctx), newer)
}

// An empty database gets its tables from the first version on.
func testFirstVersion(t *testing.T, db *dbtest.DB) {
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var rows, version int
	db.Row(t, []any{&rows, &version}, `SELECT count(*), min(version) FROM botcore_schema`)
	if rows != schema.Version-model.FirstSchemaVersion+1 || version != model.FirstSchemaVersion {
		t.Errorf("%d versions from %d on; want all from %d to %d", rows, version, model.FirstSchemaVersion, schema.Version)
	}
}

// A database from before the first release is refused by both, and nothing in it
// changes.
func testOldLayout(t *testing.T, db *dbtest.DB, layout int) {
	ctx := t.Context()
	db.Exec(t, `CREATE TABLE botcore_schema (version integer PRIMARY KEY, applied_at integer)`)
	db.Exec(t, `INSERT INTO botcore_schema VALUES ($1, 1)`, layout)
	db.Exec(t, `CREATE TABLE threads (id text)`)
	db.Exec(t, `INSERT INTO threads VALUES ('kept')`)
	tables := `SELECT count(*), min(name), max(name) FROM sqlite_schema WHERE type = 'table'`
	if db.Pool() != nil {
		tables = `SELECT count(*), min(tablename), max(tablename) FROM pg_tables WHERE schemaname = current_schema()`
	}
	for what, do := range map[string]func(context.Context) error{"Check": db.Check, "Migrate": db.Migrate} {
		err := do(ctx)
		var wrong *model.SchemaError
		if !errors.Is(err, model.ErrOldLayout) || errors.Is(err, model.ErrNotMigrated) || !errors.As(err, &wrong) || wrong.Found != layout {
			t.Errorf("%s: %v; want ErrOldLayout for layout %d", what, err, layout)
		}
		var n, version, versions int
		var first, last, id string
		db.Row(t, []any{&n, &first, &last}, tables)
		db.Row(t, []any{&versions, &version}, `SELECT count(*), max(version) FROM botcore_schema`)
		db.Row(t, []any{&id}, `SELECT max(id) FROM threads`)
		if n != 2 || first != "botcore_schema" || last != "threads" || versions != 1 || version != layout || id != "kept" {
			t.Errorf("%s left %d tables from %s to %s, %d versions up to %d and the row %q; want what was there",
				what, n, first, last, versions, version, id)
		}
	}
}
