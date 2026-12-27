package postgres_test

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// What is read all day long can look at what is unfinished, and needn't at the rest.
func TestDepthsPlans(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	// The tables are empty, so it would read them whole if it may.
	if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	for query, indexes := range map[string][]string{
		postgres.UnfinishedQuery: {"turns_"},
		postgres.WaitingQuery:    {"threads_runnable", "threads_engine"},
		postgres.LoadQuery:       {"threads_runnable", "threads_engine"},
	} {
		args := []any{10}
		if query == postgres.LoadQuery {
			args = []any{10, 10}
		}
		rows, err := tx.Query(t.Context(), `EXPLAIN `+query, args...)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		plan := strings.Join(lines, "\n")
		for _, index := range indexes {
			if !strings.Contains(plan, index) {
				t.Errorf("doesn't use %s:\n%s", index, plan)
			}
		}
		if strings.Contains(plan, "Seq Scan on threads") || strings.Contains(plan, "Seq Scan on turns") {
			t.Errorf("reads a whole table:\n%s", plan)
		}
	}
}
