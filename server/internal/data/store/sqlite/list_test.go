package sqlite

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Each walk of a list goes through its index in order, and what a page reads
// besides is found by key.
func TestListPlans(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	plan := func(query string, args ...any) string {
		t.Helper()
		args, err := bind(&s.clock, query, args)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := s.read.QueryContext(t.Context(), `EXPLAIN QUERY PLAN `+query, args...)
		if err != nil {
			t.Fatal(query, err)
		}
		defer rows.Close()
		var out strings.Builder
		for rows.Next() {
			var a, b, c int
			var line string
			if err := rows.Scan(&a, &b, &c, &line); err != nil {
				t.Fatal(err)
			}
			out.WriteString(line + "\n")
		}
		return out.String()
	}
	const id = "00000000-0000-4000-8000-000000000000"
	eng := model.Scope{"acme", "eng"}
	for _, tc := range []struct {
		f             model.ThreadFilter
		first, second string
	}{
		{model.ThreadFilter{}, "sqlite_autoindex_threads_1 (id>? AND id<?)", ""},
		{model.ThreadFilter{Status: model.ThreadIdle}, "sqlite_autoindex_threads_1 (id>? AND id<?)", ""},
		{model.ThreadFilter{IDPrefix: "abcd", Under: eng}, "sqlite_autoindex_threads_1 (id>? AND id<?)", ""},
		{model.ThreadFilter{Under: eng, IDPrefix: "abc"}, "threads_scope (scope>? AND scope<?)", ""},
		{model.ThreadFilter{Runtime: "r"}, "threads_runtime (runtime=?)", "threads_runtime (runtime=? AND id>?)"},
		{model.ThreadFilter{Status: model.ThreadParked}, "turns_tenant (status=?)", "turns_tenant (status=? AND (tenant,thread_id)>(?,?))"},
		{model.ThreadFilter{Status: model.ThreadQueued, Under: eng}, "turns_tenant (status=? AND tenant=?", ""},
	} {
		for _, after := range []store.ThreadPlace{{}, {Key: "acme/eng/", ID: id}} {
			query, args := walkQuery(tc.f, store.WalkOf(tc.f), after, 10)
			want := tc.first
			if after.ID != "" && tc.second != "" {
				want = tc.second
			}
			// The steps from thread to thread are at most as many as the page looks at.
			got := strings.NewReplacer("SCAN walked", "", "SCAN CONSTANT ROW", "").Replace(plan(query, args...))
			if !strings.Contains(got, want) || strings.Contains(got, "TEMP B-TREE") || strings.Contains(got, "SCAN") {
				t.Errorf("%+v after %+v\ndoesn't use %s:\n%s", tc.f, after, want, got)
			}
		}
	}
	for what, got := range map[string]string{"summaries": plan(summaryQuery, []string{id}), "runners": plan(runnersQuery, runnerGone, "a", 10)} {
		if strings.Contains(strings.ReplaceAll(got, "SCAN json_each", ""), "SCAN") {
			t.Errorf("%s read a whole table:\n%s", what, got)
		}
	}
	for _, tc := range []struct {
		f    store.NameFilter
		want string
	}{
		{store.NameFilter{}, "PRIMARY KEY (kind=? AND name>?)"},
		{store.NameFilter{Name: "a"}, "PRIMARY KEY (kind=? AND name=?)"},
		{store.NameFilter{IDs: []string{"t_a", "t_b"}}, "COVERING INDEX known_names_id (kind=? AND id=?"},
	} {
		tc.f.Kind = model.NameTenant
		query, args := namesQuery(tc.f, "a", 10)
		if got := plan(query, args...); !strings.Contains(got, tc.want) || strings.Contains(got, "SCAN known_names") {
			t.Errorf("the names of %+v\ndon't use %s:\n%s", tc.f, tc.want, got)
		}
	}
	for _, ids := range [][]string{nil, {"r_a", "r_b"}} {
		query, args := namesQuery(store.NameFilter{Kind: model.NameRuntime, Tenant: "a", IDs: ids}, "a", 10)
		if got := plan(query, args...); !strings.Contains(got, "PRIMARY KEY (tenant=? AND runtime") || strings.Contains(got, "SCAN known") {
			t.Errorf("the runtimes of a tenant with the identifiers %q:\n%s", ids, got)
		}
	}
	turns := plan(turnsQuery, id, 1<<62, 0, 11, "", 101)
	for _, want := range []string{"sqlite_autoindex_turns_2 (thread_id=? AND n>? AND n<?)", "sqlite_autoindex_steps_1 (turn_id=? AND key>?)"} {
		if !strings.Contains(turns, want) {
			t.Errorf("the turns don't use %s:\n%s", want, turns)
		}
	}
	if strings.Contains(turns, "TEMP B-TREE") || strings.Contains(turns, "SCAN turns") || strings.Contains(turns, "SCAN steps") {
		t.Errorf("the turns are sorted or read whole:\n%s", turns)
	}
}

// The turns behind those that fill a page are not read: some stops when it is told to.
func TestSomeStops(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	var i, n int
	if err := s.reader().some(t.Context(), []any{&i}, func() bool { n++; return i < 3 },
		`WITH RECURSIVE g (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g) SELECT i FROM g`); err != nil || n != 3 {
		t.Errorf("it was called %d times, %v", n, err)
	}
}
