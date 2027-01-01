package schema

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// The migrations themselves run in the store suite, where there is a
// database.
func TestMigrationsAreNumberedUpToVersion(t *testing.T) {
	later := NewLater("SELECT 1", "SELECT 1")
	for _, s := range []source{shipped, later.source} {
		for _, database := range []string{"postgres", "sqlite"} {
			all, err := s.migrations(database, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(all) != s.last-first+1 || all[0].version != first {
				t.Errorf("%s has %d migrations from version %d on; want them from %d to %d",
					database, len(all), all[0].version, first, s.last)
			}
			if fresh, err := s.migrations(database, 0, true); err != nil || len(fresh) != len(all) {
				t.Errorf("a new %s gets %d migrations, %v; want %d", database, len(fresh), err, len(all))
			}
			for found := first; found <= s.last; found++ {
				left, err := s.migrations(database, found, false)
				if err != nil || len(left) != s.last-found {
					t.Errorf("%s at version %d needs %d migrations, %v; want %d", database, found, len(left), err, s.last-found)
				}
				if _, err = s.migrations(database, found, true); (err != nil) != (found < s.last) {
					t.Errorf("%s at version %d, if only a new one may be migrated: %v", database, found, err)
				}
			}
		}
	}
	// 100 to 107 were the versions of databases that were only ever tried out.
	for found, want := range map[int]error{1: model.ErrOldLayout, 11: model.ErrOldLayout, 100: model.ErrOldLayout, 107: model.ErrOldLayout, first - 1: model.ErrOldLayout, Version + 1: model.ErrSchemaTooNew} {
		_, err := shipped.migrations("postgres", found, false)
		for _, err := range []error{err, checkVersion(found, nil)} {
			var wrong *model.SchemaError
			if !errors.As(err, &wrong) || wrong.Found != found {
				t.Errorf("at version %d: %v; want a model.SchemaError that names it", found, err)
			}
			for _, kind := range []error{model.ErrNotMigrated, model.ErrSchemaTooNew, model.ErrOldLayout} {
				if errors.Is(err, kind) != (kind == want) {
					t.Errorf("at version %d: %q is %q: %v", found, err, kind, kind != want)
				}
			}
		}
	}
	if err := checkVersion(0, nil); !errors.Is(err, model.ErrNotMigrated) || errors.Is(err, model.ErrOldLayout) {
		t.Errorf("without tables: %v; want model.ErrNotMigrated", err)
	}
}

// A table of the installation that was lost is made again as the migrations make it.
func TestInstallationIsTheSameAgain(t *testing.T) {
	plain := func(sql string) string {
		sql = regexp.MustCompile(`--.*`).ReplaceAllString(sql, "")
		return strings.Join(strings.Fields(strings.ReplaceAll(sql, "IF NOT EXISTS ", "")), "")
	}
	for database, again := range map[string]string{"postgres": addInstallationPostgres, "sqlite": addInstallationSQLite} {
		all, err := shipped.migrations(database, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plain(all[0].sql), plain(again)+";") {
			t.Errorf("the first migration for %s makes another table than\n%s", database, again)
		}
	}
}
