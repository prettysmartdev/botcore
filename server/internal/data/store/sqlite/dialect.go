package sqlite

import (
	"strings"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// dialect has SQLite's words for the operations that both stores share.
var dialect = ops.New(ops.Dialect{
	Now:      `:now`,
	In:       `IN (SELECT value FROM json_each(%s))`,
	Rows:     `SELECT value AS id FROM json_each(%s)`,
	IsUnique: isUnique,
})

// uniques are the columns of the unique indexes that the operations ask for. SQLite
// names these in its error and not the index.
var uniques = map[string]string{
	ops.BotVersions: "bots.name, bots.version",
}

// isUnique implements ops.Dialect.IsUnique.
func isUnique(err error, index string) bool {
	return code(err) == sqlite3.SQLITE_CONSTRAINT &&
		strings.Contains(err.Error(), "UNIQUE constraint failed: "+uniques[index]+" (")
}
