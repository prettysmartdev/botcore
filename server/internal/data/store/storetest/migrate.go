package storetest

import (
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
		var wrong *schema.VersionError
		if !errors.As(err, &wrong) || wrong.Found != found {
			t.Fatalf("%s: %v; want a VersionError for version %d", what, err, found)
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
	db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) SELECT 99, applied_at FROM botcore_schema WHERE version = $1`, schema.Version)
	refused("Check on a newer database", db.Check(ctx), 99)
	refused("Migrate on a newer database", db.Migrate(ctx), 99)
}
