package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// ErrStandby means that the server only replays what another one stores. A feed
// that is read there would skip events: a standby shows neither the locks of
// those who store events nor all that is committed.
var ErrStandby = errors.New("this Postgres server is a standby or still recovering, and botcore works only on the primary")

// minVersion is the oldest Postgres that botcore works on, as
// server_version_num has it. An older one doesn't always tell since when it
// keeps its statistics, which is how a crash is noticed that took commits back.
const minVersion = 150000

// ErrOldServer means that the server is older than Postgres 15.
var ErrOldServer = errors.New("this Postgres server is too old, and botcore needs version 15 or later")

func standby() error {
	return &model.FixError{Err: ErrStandby,
		Fix: "point BOTCORE_DATABASE_URL at the primary; after a failover, promote the standby first"}
}

// usable says whether botcore can work on a server.
func usable(recovering bool, version int) error {
	switch {
	case version < minVersion:
		return &model.FixError{Err: fmt.Errorf("%w: it is version %d", ErrOldServer, version/10000),
			Fix: "upgrade Postgres, and run \"botcore generation raise\" after it"}
	case recovering:
		return standby()
	}
	return nil
}

// CheckServer makes a configuration refuse every connection to a server that is
// in recovery or too old. Of several hosts in a URL, the driver then takes the
// primary.
func CheckServer(cfg *pgx.ConnConfig) {
	next := cfg.ValidateConnect // what the URL asks for
	cfg.ValidateConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		res := conn.ExecParams(ctx, `SELECT pg_is_in_recovery(), current_setting('server_version_num')`, nil, nil, nil, nil).Read()
		if res.Err != nil {
			return res.Err
		}
		version, _ := strconv.Atoi(string(res.Rows[0][1]))
		if err := usable(string(res.Rows[0][0]) != "f", version); err != nil {
			return err
		}
		if next != nil {
			return next(ctx, conn)
		}
		return nil
	}
}
