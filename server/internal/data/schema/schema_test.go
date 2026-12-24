package schema

import (
	"errors"
	"testing"
)

// The migrations themselves run in the store suite, where there is a
// database.
func TestMigrationsAreNumberedUpToVersion(t *testing.T) {
	for database, first := range map[string]int{"postgres": 1, "sqlite": 2} {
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
		var wrong *VersionError
		if _, err := migrations(database, Version+1); !errors.As(err, &wrong) || wrong.Found != Version+1 {
			t.Errorf("%s at a newer version: %v; want a VersionError that names it", database, err)
		}
	}
}
