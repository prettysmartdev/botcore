package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// dbErr gives an error of the driver its meaning for the callers of the
// store: model.ErrInvalid for a value the database refused, and
// model.ErrUnavailable for an outage. Other errors pass through. ctx is the
// one the failed call ran under: if it is done, that is the reason.
func dbErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if why := refusedValue(err); why != "" {
		// Without the driver's text, which is about SQL.
		return fmt.Errorf("%w: %s", model.ErrInvalid, why)
	}
	if ctx.Err() == nil && !errors.Is(err, model.ErrUnavailable) && isOutage(err) {
		return fmt.Errorf("%w: %w", model.ErrUnavailable, err)
	}
	return store.Outage(ctx, err)
}

// refusedValue says in plain words why the database can't store a value.
// Empty if that is not what err is about.
func refusedValue(err error) string {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return ""
	}
	switch {
	case pg.Code == "22021", pg.Code == "22P05":
		return "a value contains a zero byte or text that is not UTF-8"
	case pg.Code == "22P02":
		return "a value is not valid JSON"
	case pg.Code == "54000", pg.ConstraintName == "inbox_key_fits":
		return "a key or another value is too long to store"
	case strings.HasPrefix(pg.Code, "22"):
		return "a value is out of range or has the wrong form"
	}
	return ""
}

// IsOutage reports whether err, from a call under ctx, means that the database
// could not be reached or was lost. It is for package database, whose calls are
// not the store's.
func IsOutage(ctx context.Context, err error) bool { return ctx.Err() == nil && isOutage(err) }

// isOutage reports whether err means that the database could not be
// reached, closed the connection, or gave the transaction up because of
// others. The same work may succeed later.
func isOutage(err error) bool {
	// First, because a connect timeout of the pool's own also looks like a
	// context's deadline.
	var connect *pgconn.ConnectError
	if errors.As(err, &connect) {
		return true
	}
	// A context of the caller's that is narrower than ours.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "57P01", "57P02", "57P03", // shut down, crashed, or starting up
			"25P03", "57P05", // closed for being idle too long
			"53300",          // too many connections
			"40001", "40P01", // serialisation failure, deadlock
			"55P03": // waited too long for a lock
			return true
		}
		return strings.HasPrefix(pg.Code, "08") // connection failures
	}
	var network net.Error
	return errors.As(err, &network) || pgconn.SafeToRetry(err) ||
		errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
