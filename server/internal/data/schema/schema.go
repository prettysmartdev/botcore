// Package schema holds botcore's own tables as numbered migrations, for each
// database it supports. It never touches an app's tables.
//
// A schema version means the same on every database: what the tables can
// hold. A change to the tables adds a migration with the next number for
// each of them.
package schema

import (
	"embed"
	"fmt"
	"io/fs"
	"path"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Version is the schema version this build works with: the number of the
// last migration.
const Version = model.SchemaVersion

// first is the version of the first migration, which makes all tables.
const first = model.FirstSchemaVersion

// The errors are in model. These are their older names.
var (
	ErrNotMigrated = model.ErrNotMigrated
	ErrNewer       = model.ErrSchemaTooNew
	ErrOldLayout   = model.ErrOldLayout
)

// VersionError says that a database is not at Version.
type VersionError = model.SchemaError

// checkVersion returns a VersionError unless found is Version.
func checkVersion(found int, err error) error {
	if err != nil {
		return fmt.Errorf("read the database schema version: %w", err)
	}
	if found != Version {
		return &VersionError{Found: found}
	}
	return nil
}

//go:embed migrations
var files embed.FS

// A migration brings a database to a version.
type migration struct {
	version int
	sql     string
}

// migrations returns what a database at version found still needs, in
// order. A database newer than Version, or with a layout from before the first
// migration, is an error.
//
// The files of a database are numbered from first up to Version with none
// missing.
func migrations(database string, found int) ([]migration, error) {
	if wrong := (&VersionError{Found: found}); found > Version || wrong.Is(ErrOldLayout) {
		return nil, wrong
	}
	dir := path.Join("migrations", database)
	entries, err := fs.ReadDir(files, dir)
	if err != nil {
		return nil, err
	}
	var out []migration
	next := first
	for _, e := range entries {
		number, _, _ := strings.Cut(e.Name(), "_")
		if v, err := strconv.Atoi(number); err != nil || v != next {
			return nil, fmt.Errorf("migration %d for %s is missing: found %s in its place", next, database, e.Name())
		}
		sql, err := fs.ReadFile(files, path.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		if next > found {
			out = append(out, migration{version: next, sql: string(sql)})
		}
		next++
	}
	if next != Version+1 {
		return nil, fmt.Errorf("migration %d for %s is missing", next, database)
	}
	return out, nil
}
