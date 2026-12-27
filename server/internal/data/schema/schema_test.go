package schema

import (
	"errors"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"testing"
)

// The migrations themselves run in the store suite, where there is a
// database.
func TestMigrationsAreNumberedUpToVersion(t *testing.T) {
	for _, database := range []string{"postgres", "sqlite"} {
		all, err := migrations(database, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != Version-first+1 || all[0].version != first {
			t.Errorf("%s has %d migrations from version %d on; want them from %d to %d",
				database, len(all), all[0].version, first, Version)
		}
		if fresh, err := migrations(database, 0, true); err != nil || len(fresh) != len(all) {
			t.Errorf("a new %s gets %d migrations, %v; want %d", database, len(fresh), err, len(all))
		}
		for found := first; found <= Version; found++ {
			left, err := migrations(database, found, false)
			if err != nil || len(left) != Version-found {
				t.Errorf("%s at version %d needs %d migrations, %v; want %d", database, found, len(left), err, Version-found)
			}
			_, err = migrations(database, found, true)
			if errors.Is(err, model.ErrNotMigrated) != (found < Version) {
				t.Errorf("%s at version %d, if only a new one may be migrated: %v", database, found, err)
			}
		}
		for found, want := range map[int]error{1: model.ErrOldLayout, 11: model.ErrOldLayout, 99: model.ErrOldLayout, Version + 1: model.ErrSchemaTooNew} {
			_, err := migrations(database, found, false)
			for _, err := range []error{err, checkVersion(found, nil)} {
				var wrong *model.SchemaError
				if !errors.As(err, &wrong) || wrong.Found != found {
					t.Errorf("%s at version %d: %v; want a model.SchemaError that names it", database, found, err)
				}
				for _, kind := range []error{model.ErrNotMigrated, model.ErrSchemaTooNew, model.ErrOldLayout} {
					if errors.Is(err, kind) != (kind == want) {
						t.Errorf("%s at version %d: %q is %q: %v", database, found, err, kind, kind != want)
					}
				}
			}
		}
	}
	if err := checkVersion(0, nil); !errors.Is(err, model.ErrNotMigrated) || errors.Is(err, model.ErrOldLayout) {
		t.Errorf("without tables: %v; want model.ErrNotMigrated", err)
	}
}
