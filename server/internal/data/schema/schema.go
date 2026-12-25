// Package schema holds botcore's own tables as numbered migrations, for each
// database it supports. It never touches an app's tables.
//
// A schema version means the same on every database: what the tables can
// hold. A change to the tables adds a migration with the next number for
// each of them.
package schema

import (
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strconv"
	"strings"
)

// Version is the schema version this build works with: the number of the
// last migration.
const Version = 11

// What a VersionError is, for errors.Is.
var (
	// ErrNotMigrated: the tables are not there or older than this build, and
	// migrating helps.
	ErrNotMigrated = errors.New("botcore's tables are not migrated")
	// ErrNewer: the tables are newer than this build. Migrating doesn't help,
	// because a schema never goes back.
	ErrNewer = errors.New("botcore's tables are newer than this build")
)

// VersionError says that a database is not at Version. Found is 0 if
// botcore's tables are not there.
type VersionError struct{ Found int }

// Is makes it one of ErrNotMigrated and ErrNewer.
func (e *VersionError) Is(target error) bool {
	if e.Found > Version {
		return target == ErrNewer
	}
	return target == ErrNotMigrated
}

func (e *VersionError) Error() string {
	return fmt.Sprintf("the database has botcore schema version %d, but this build expects version %d", e.Found, Version)
}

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
// order. A database newer than Version is an error.
//
// The files of a database are numbered up to Version with none missing. The
// first has the number of the version that first supported the database, and
// makes all the tables of that version.
func migrations(database string, found int) ([]migration, error) {
	if found > Version {
		return nil, &VersionError{Found: found}
	}
	dir := path.Join("migrations", database)
	entries, err := fs.ReadDir(files, dir)
	if err != nil {
		return nil, err
	}
	var out []migration
	next := Version - len(entries) + 1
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
	return out, nil
}
