package schema

import (
	"errors"
	"testing"
)

// The migrations themselves run in the store suite, where there is a
// database.
func TestMigrationsAreNumberedUpToVersion(t *testing.T) {
	for _, database := range []string{"postgres", "sqlite"} {
		all, err := migrations(database, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != Version-first+1 || all[0].version != first {
			t.Errorf("%s has %d migrations from version %d on; want them from %d to %d",
				database, len(all), all[0].version, first, Version)
		}
		for found := first; found <= Version; found++ {
			left, err := migrations(database, found)
			if err != nil || len(left) != Version-found {
				t.Errorf("%s at version %d needs %d migrations, %v; want %d", database, found, len(left), err, Version-found)
			}
		}
		for found, want := range map[int]error{1: ErrOldLayout, 11: ErrOldLayout, 99: ErrOldLayout, Version + 1: ErrNewer} {
			_, err := migrations(database, found)
			for _, err := range []error{err, checkVersion(found, nil)} {
				var wrong *VersionError
				if !errors.As(err, &wrong) || wrong.Found != found {
					t.Errorf("%s at version %d: %v; want a VersionError that names it", database, found, err)
				}
				for _, kind := range []error{ErrNotMigrated, ErrNewer, ErrOldLayout} {
					if errors.Is(err, kind) != (kind == want) {
						t.Errorf("%s at version %d: %q is %q: %v", database, found, err, kind, kind != want)
					}
				}
			}
		}
	}
	if err := checkVersion(0, nil); !errors.Is(err, ErrNotMigrated) || errors.Is(err, ErrOldLayout) {
		t.Errorf("without tables: %v; want ErrNotMigrated", err)
	}
}
