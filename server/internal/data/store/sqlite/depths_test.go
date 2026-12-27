package sqlite

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// What is read all day long looks at what is unfinished, and never at the rest.
func TestDepthsPlans(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	for query, indexes := range map[string][]string{
		unfinishedQuery: {"turns_tenant"},
		waitingQuery:    {"threads_runnable", "threads_engine"},
		loadQuery:       {"threads_runnable", "threads_engine"},
	} {
		values := []any{10}
		if query == loadQuery {
			values = []any{10, 10}
		}
		args, err := bind(&s.clock, query, values)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := s.read.QueryContext(t.Context(), `EXPLAIN QUERY PLAN `+query, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var a, b, c int
			var line string
			if err := rows.Scan(&a, &b, &c, &line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		for _, index := range indexes {
			if !strings.Contains(plan.String(), index) {
				t.Errorf("%s\ndoesn't use %s:\n%s", query, index, plan.String())
			}
		}
		if regexp.MustCompile(`(?m)SCAN (turns|threads)$`).MatchString(plan.String()) {
			t.Errorf("%s\nreads a whole table:\n%s", query, plan.String())
		}
	}
}
