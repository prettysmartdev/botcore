package storetest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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

// An upgrade goes one version at a time from 3, with rows that each version
// wrote. A test of a store runs in the store's directory.
func testUpgrade(t *testing.T, db *dbtest.DB) {
	ctx := t.Context()
	database := "sqlite"
	if db.Pool() != nil {
		database = "postgres"
	}
	at := db.Time(time.Now())
	to := func(version int) {
		t.Helper()
		files, err := filepath.Glob(fmt.Sprintf("../../schema/migrations/%s/%04d_*.sql", database, version))
		if err != nil || len(files) != 1 {
			t.Fatalf("migration %d: %v, %v", version, files, err)
		}
		sql, err := os.ReadFile(files[0])
		if err != nil {
			t.Fatal(err)
		}
		db.Exec(t, string(sql))
		db.Exec(t, `INSERT INTO botcore_schema (version, applied_at) VALUES ($1, $2)`, version, at)
	}
	const three, four = "00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000004"
	thread := func(id, tenant string) {
		t.Helper()
		db.Exec(t, `INSERT INTO threads (id, tenant, scope, labels, runtime, root_id, last_seq, next_turn, epoch, owner, lease_until, ready_at, created_at)
			VALUES ($1, $2, $3, '{}', 'r', $1, 2, 2, 1, 'w', $4, $4, $4)`, id, tenant, tenant+"/eng/", at)
		for seq, typ := range []string{tenant + " 1", tenant + " 2"} {
			db.Exec(t, `INSERT INTO events (thread_id, seq, type, created_at) VALUES ($1, $2, $3, $4)`, id, seq+1, typ, at)
		}
	}

	if database == "postgres" {
		db.Exec(t, `CREATE TABLE botcore_schema (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())`)
		to(1)
	} else {
		db.Exec(t, `CREATE TABLE botcore_schema (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL) STRICT`)
	}
	to(2)
	to(3)
	thread(three, "acme")
	db.Exec(t, `INSERT INTO turns (id, thread_id, n, input, status, attempts, epoch, created_at) VALUES ($1, $1, 1, '[]', 'running', 1, 1, $2)`, three, at)
	db.Exec(t, `INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch, created_at) VALUES ($1, 's', 'step', 1, 'begun', 1, 1, $2)`, three, at)
	db.Exec(t, `INSERT INTO deletions (thread_id, runtime, scope, refs, created_at) VALUES ($1, 'r', 'acme/eng/', '{}', $2)`, three, at)
	to(4)
	thread(four, "other")
	db.Exec(t, `INSERT INTO turns (id, thread_id, tenant, n, input, created_at) VALUES ($1, $1, 'other', 1, '[]', $2)`, four, at)
	lists := `'[]', '[]', '[]'`
	if database == "postgres" {
		lists = `'{}', '{}', '{}'`
	}
	db.Exec(t, `INSERT INTO tokens (id, kind, name, hash, scope, verbs, runtimes, tenants, created_at)
		VALUES ('t', 'admin', 'ops', 'h', '', `+lists+`, $1)`, at)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}

	s := &suite{T: t, ctx: ctx, s: db.Store, db: db}
	tok, err := s.s.Token(ctx, "t")
	s.ok(err)
	s.equal(tok.Name, "ops")
	for _, th := range []string{three, four} {
		_, err := s.s.Submit(ctx, th, store.Submission{MaxTenant: 1})
		s.is(err, model.ErrBusy) // the open turn counts for its tenant
	}
	gone, err := s.s.TakeDeletions(ctx, []store.RuntimeVersion{{Name: "r", Tenant: "acme"}}, time.Minute, 10)
	s.ok(err)
	s.equal(len(gone), 1)
	// The events of every version are in the feed, and new ones come after them.
	s.append(model.Lease{Thread: three, Epoch: 1, Owner: "w"}, "acme 3")
	all, _ := s.follow(s.tail(1), model.Position{}, 5)
	s.equal(all[len(all)-1].Type, "acme 3")
	got := types(all)
	slices.Sort(got)
	s.equal(got, []string{"acme 1", "acme 2", "acme 3", "other 1", "other 2"})
	acme, _ := s.follow(s.feed(model.Selector{Under: model.Scope{"acme", "eng"}}, 2), model.Position{}, 3)
	s.equal(types(acme), []string{"acme 1", "acme 2", "acme 3"})
	texts, err := s.s.TextSteps(ctx, []store.TextKey{{Lease: model.Lease{Thread: three, Epoch: 1, Owner: "w"}, Turn: three, Step: "s"}})
	s.ok(err)
	s.equal(texts[0].Attempt, 1)
}
