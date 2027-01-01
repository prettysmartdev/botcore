package schema

import (
	"context"
	"database/sql"
	"fmt"
	"testing/fstest"
)

// Later is what a later botcore has: the migrations of this one, and after them more that
// are the same for both databases. Until there is a second migration, this is how one is
// applied to a database that is in use.
type Later struct{ source }

// NewLater makes it from what each migration after Version does.
func NewLater(after ...string) Later {
	all := fstest.MapFS{}
	for _, database := range []string{"postgres", "sqlite"} {
		shipped, err := shipped.migrations(database, 0, false)
		if err != nil {
			panic(err)
		}
		for i := range after {
			shipped = append(shipped, migration{Version + 1 + i, after[i]})
		}
		for _, m := range shipped {
			all[fmt.Sprintf("migrations/%s/%04d_test.sql", database, m.version)] = &fstest.MapFile{Data: []byte(m.sql)}
		}
	}
	return Later{source{all, Version + len(after)}}
}

// Postgres is MigratePostgres, or MigrateNewPostgres with onlyNew.
func (l Later) Postgres(ctx context.Context, conn PostgresBeginner, onlyNew bool) ([]int, error) {
	return l.migratePostgres(ctx, conn, onlyNew)
}

// SQLite is the same as Postgres for SQLite.
func (l Later) SQLite(ctx context.Context, db *sql.DB, onlyNew bool) ([]int, error) {
	return l.migrateSQLite(ctx, db, onlyNew)
}
