package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// ErrStandby means that the server only replays what another one stores. A feed
// that is read there would skip events: a standby shows neither the locks of
// those who store events nor all that is committed.
var ErrStandby = errors.New("this Postgres server is a standby or still recovering, and botcore works only on the primary")

func standby() error {
	return &model.FixError{Err: ErrStandby,
		Fix: "point BOTCORE_DATABASE_URL at the primary; after a failover, promote the standby first"}
}

// Primary makes a configuration refuse every connection to a server that is in
// recovery. Of several hosts in a URL, the driver then takes the primary.
func Primary(cfg *pgx.ConnConfig) {
	next := cfg.ValidateConnect // what the URL asks for
	cfg.ValidateConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		res := conn.ExecParams(ctx, `SELECT pg_is_in_recovery()`, nil, nil, nil, nil).Read()
		if res.Err != nil {
			return res.Err
		}
		if len(res.Rows) != 1 || string(res.Rows[0][0]) != "f" {
			return standby()
		}
		if next != nil {
			return next(ctx, conn)
		}
		return nil
	}
}
