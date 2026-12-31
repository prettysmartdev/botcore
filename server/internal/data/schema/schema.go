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

// checkVersion returns a model.SchemaError unless found is Version.
func checkVersion(found int, err error) error {
	if err != nil {
		return fmt.Errorf("read the database schema version: %w", err)
	}
	if found != Version {
		return &model.SchemaError{Found: found}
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

// Every migration to Version also makes the table of the installation if it isn't
// there: tables can get lost when others are restored. Its row is the check value of
// the installation's key, which the first instance that starts stores. A migration
// has no key and stores none.
const (
	addInstallationPostgres = `CREATE TABLE IF NOT EXISTS installation (
			one       boolean PRIMARY KEY DEFAULT true CHECK (one),
			key_check bytea NOT NULL CHECK (octet_length(key_check) = 32))`
	addInstallationSQLite = `CREATE TABLE IF NOT EXISTS installation (
			one       INTEGER PRIMARY KEY DEFAULT 1 CHECK (one = 1),
			key_check BLOB NOT NULL CHECK (length(key_check) = 32)) STRICT`
)

// migrations returns what a database at version found still needs, in
// order. A database newer than Version, or with a layout from before the first
// migration, is an error. With onlyNew, so is an older one that has tables.
//
// The files of a database are numbered from first up to Version with none
// missing.
func migrations(database string, found int, onlyNew bool) ([]migration, error) {
	if wrong := (&model.SchemaError{Found: found}); found > Version || wrong.Is(model.ErrOldLayout) || onlyNew && 0 < found && found < Version {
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
