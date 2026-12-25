package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io/fs"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// dbErr gives an error of the driver its meaning for the callers of the
// store: model.ErrUnavailable for an outage, and the context's own error for
// a call that the caller gave up. Other errors pass through. ctx is the one
// the failed call ran under.
func dbErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if cause := ctx.Err(); cause != nil {
		if !errors.Is(err, cause) && isCut(err) {
			err = fmt.Errorf("%w: %w", cause, err)
		}
		return store.Outage(ctx, err)
	}
	if code(err) == sqlite3.SQLITE_TOOBIG {
		return fmt.Errorf("%w: a value is too long to store", model.ErrInvalid)
	}
	if !errors.Is(err, model.ErrUnavailable) && isOutage(err) {
		return fmt.Errorf("%w: %w", model.ErrUnavailable, err)
	}
	return err
}

// code is SQLite's primary result code, or 0 if err is not from SQLite.
func code(err error) int {
	var e *sqlite.Error
	if !errors.As(err, &e) {
		return 0
	}
	return e.Code() & 0xff
}

// isCut reports whether err is what the driver says when the context ended
// in the middle of its work.
func isCut(err error) bool {
	return code(err) == sqlite3.SQLITE_INTERRUPT || errors.Is(err, sql.ErrTxDone)
}

// IsOutage reports whether err, from a call under ctx, means that the file could
// not be opened, read or written. It is for package database, whose calls are
// not the store's.
func IsOutage(ctx context.Context, err error) bool {
	return ctx.Err() == nil && (isOutage(err) || errors.Is(err, fs.ErrPermission))
}

// IsLocked reports whether err means that another program has the file locked.
func IsLocked(err error) bool {
	switch code(err) {
	case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_PROTOCOL:
		return true
	}
	return false
}

// isOutage reports whether err means that another process kept the file
// locked, or that the file could not be read or written. The same work may
// succeed later.
func isOutage(err error) bool {
	switch code(err) {
	case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_PROTOCOL,
		sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_FULL:
		return true
	}
	return errors.Is(err, driver.ErrBadConn)
}
