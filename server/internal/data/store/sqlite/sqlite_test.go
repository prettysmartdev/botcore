package sqlite_test

import (
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/store/storetest"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) *dbtest.DB { return dbtest.SQLite(t) })
}
