package schema

import "testing"

// Migrate itself is tested with the Postgres store, where there is a
// database.
func TestMigrationsAreNumberedUpToVersion(t *testing.T) {
	all, err := migrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != Version {
		t.Fatalf("%d migrations for version %d", len(all), Version)
	}
}
