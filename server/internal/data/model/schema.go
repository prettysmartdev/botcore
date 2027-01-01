package model

import "fmt"

// SchemaVersion is the version of botcore's tables that this build works with. It is
// here and not with the migrations because SchemaError names it. A new migration
// raises it.
const SchemaVersion = 200

// FirstSchemaVersion is the version of the migration that makes all tables, and the oldest
// that can be migrated. The layouts below it are from before the first release. Nothing
// upgrades them.
const FirstSchemaVersion = 200

// SchemaError says that a database is not at SchemaVersion. Found is 0 if botcore's
// tables are not there.
type SchemaError struct{ Found int }

// oldLayout reports whether the tables are from before the first release.
func (e *SchemaError) oldLayout() bool { return 0 < e.Found && e.Found < FirstSchemaVersion }

// Is makes it one of ErrNotMigrated, ErrSchemaTooNew and ErrOldLayout.
func (e *SchemaError) Is(target error) bool {
	switch {
	case e.Found > SchemaVersion:
		return target == ErrSchemaTooNew
	case e.oldLayout():
		return target == ErrOldLayout
	}
	return target == ErrNotMigrated
}

func (e *SchemaError) Error() string {
	if e.oldLayout() {
		return fmt.Sprintf("the database has layout %d of a botcore from before the first release, and there is no upgrade from it", e.Found)
	}
	return fmt.Sprintf("the database has botcore schema version %d, but this build expects version %d", e.Found, SchemaVersion)
}
