package model

import "errors"

// Errors the data layer returns. Layer 2 maps them to codes; anything else
// becomes an internal error. Wrap them with %w to add what and why.
var (
	// ErrLeaseLost: the epoch or owner no longer matches, or the thread is
	// gone. The whole transaction was rolled back.
	ErrLeaseLost = errors.New("lease lost")
	ErrNotFound  = errors.New("not found")
	// ErrBusy: a queue limit is reached.
	ErrBusy = errors.New("busy")
	// ErrInvalid: the input is wrong and a retry won't help.
	ErrInvalid = errors.New("invalid")
	// ErrDenied: the caller may not do this.
	ErrDenied = errors.New("denied")
	// ErrLimit: a tree limit is reached.
	ErrLimit = errors.New("limit exceeded")
	// ErrUnavailable: the database could not be reached or cut the work
	// short. Usually nothing was stored, but the outcome of a commit that
	// was cut is unknown, so only a call that is safe to repeat should be
	// retried.
	ErrUnavailable = errors.New("unavailable")
	// ErrHasChildren: a thread with children can only be deleted as a tree.
	ErrHasChildren = errors.New("thread has children")
)

// Why botcore can't start. The first three are what a SchemaError is.
var (
	// ErrNotMigrated: the tables are not there or older than this build, and
	// migrating helps.
	ErrNotMigrated = errors.New("botcore's tables are not migrated")
	// ErrSchemaTooNew: the tables are newer than this build. Migrating doesn't
	// help, because a schema never goes back.
	ErrSchemaTooNew = errors.New("botcore's tables are newer than this build")
	// ErrOldLayout: the tables are from before the first release. Migrating
	// doesn't help, because there is no upgrade from them.
	ErrOldLayout = errors.New("botcore's tables are from before its first release")
	// ErrUnreachable: the database could not be reached or opened, or was lost
	// meanwhile. The same call may work later.
	ErrUnreachable = errors.New("can't reach the database")
	// ErrConfig: a setting or an option is wrong.
	ErrConfig = errors.New("bad configuration")
	// ErrRefused: the server of the database answered, and the connection can't be used,
	// for example because it knows no such user or database. It is an ErrConfig too, but
	// somebody can change the server and not the setting.
	ErrRefused = errors.New("refused by the database")
)

// FixError adds what the caller can do about an error.
type FixError struct {
	Err error
	Fix string
}

func (e *FixError) Error() string { return e.Err.Error() }

// Unwrap returns the error the fix is for.
func (e *FixError) Unwrap() error { return e.Err }
