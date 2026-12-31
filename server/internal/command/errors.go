package command

import (
	"context"
	"errors"
	"log/slog"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
)

// Code names a kind of failure. The set is the same in every SDK.
type Code int

const (
	CodeInternal Code = iota
	CodeLeaseLost
	CodeBusy
	CodeDenied
	CodeNotFound
	CodeUnsupportedVersion
	CodeInvalid
	CodeLimitExceeded
	CodeHasChildren
	// CodeUnauthenticated is CodeDenied for a call without a token that lets it
	// in. SDKs see no difference. HTTP does: it is 401 and not 403.
	CodeUnauthenticated
	// CodeUnavailable is not botcore's own failure: the call was cut short
	// or the database could not be reached, and a retry may work.
	CodeUnavailable
)

// Label is the code as a word, for telemetry.
func (c Code) Label() string {
	switch c {
	case CodeLeaseLost:
		return "lease_lost"
	case CodeBusy:
		return "busy"
	case CodeDenied:
		return "denied"
	case CodeNotFound:
		return "not_found"
	case CodeUnsupportedVersion:
		return "unsupported_version"
	case CodeInvalid:
		return "invalid"
	case CodeLimitExceeded:
		return "limit_exceeded"
	case CodeHasChildren:
		return "has_children"
	case CodeUnauthenticated:
		return "unauthenticated"
	case CodeUnavailable:
		return "unavailable"
	}
	return "internal"
}

// Error is a failure a caller can see: a code, a clear message and, where
// there is one, a fix.
type Error struct {
	Code    Code
	Message string
	Fix     string
	// wrongKey: the installation key is not the database's.
	wrongKey bool
}

func (e *Error) Error() string { return e.Message }

// Is reports whether the error is ErrWrongKey.
func (e *Error) Is(target error) bool { return e.wrongKey && target == ErrWrongKey }

// Unauthenticated builds the error for a call without a token that lets it in.
func Unauthenticated(msg string) *Error {
	return &Error{Code: CodeUnauthenticated, Message: msg,
		Fix: "send one that \"botcore token create\" printed as \"Authorization: Bearer <token>\"; for \"botcore dev\" it is the one in dev.env"}
}

// UnsupportedVersion builds the error for a protocol version botcore
// doesn't speak, or for a call that names none.
func UnsupportedVersion(got string) *Error {
	if got == "" {
		return &Error{Code: CodeUnsupportedVersion,
			Message: "the call names no protocol version; this botcore speaks version " + ProtocolVersion,
			Fix:     "use one of botcore's SDKs, or send the header \"Botcore-Protocol-Version: " + ProtocolVersion + "\""}
	}
	return &Error{Code: CodeUnsupportedVersion,
		Message: "protocol version " + got + " is not supported; this botcore speaks version " + ProtocolVersion,
		Fix:     "upgrade botcore first, then the runners and clients"}
}

// TooMuch builds the error for a part of a message that is over its limit. env
// is the variable that sets the limit, or empty if none does.
func TooMuch(part string, got, most int, unit, env string) *Error {
	e := invalid("%s has %d %s, and the most is %d", part, got, unit, most)
	if e.Fix = "send less"; env != "" {
		e.Fix += ", or raise " + env + " at botcore"
	}
	return e
}

// RequestTooBig builds the error for a request whose body is over the limit.
func RequestTooBig(most int) *Error {
	e := invalid("the request has more than %d bytes, which is the most", most)
	e.Fix = "send less at once, or raise " + config.EnvMaxRequest + " at botcore"
	return e
}

// ProtocolVersion is the protocol this server speaks.
const ProtocolVersion = "2"

// errorFrom turns an error from the layers below into one a caller may
// see. What it doesn't know becomes an internal error, which is logged in
// full and shown without detail.
func errorFrom(ctx context.Context, log *slog.Logger, op string, err error) *Error {
	var ce *Error
	var version *model.SchemaError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ce):
		return ce
	case errors.As(err, &version):
		return &Error{Code: CodeUnsupportedVersion, Message: version.Error(),
			Fix: versionFix(version) + "; on Postgres, botcore's tables must also be on the search_path"}
	case errors.Is(err, model.ErrLeaseLost):
		return &Error{Code: CodeLeaseLost, Message: err.Error(),
			Fix: "stop the work and drop the instance; another owner has the thread or it was deleted"}
	case errors.Is(err, model.ErrNotFound):
		return &Error{Code: CodeNotFound, Message: err.Error()}
	case errors.Is(err, model.ErrBusy):
		return &Error{Code: CodeBusy, Message: err.Error(), Fix: "try again when earlier turns have finished"}
	case errors.Is(err, model.ErrInvalid), errors.Is(err, model.ErrDenied):
		e := &Error{Code: CodeInvalid, Message: err.Error()}
		if errors.Is(err, model.ErrDenied) {
			e.Code = CodeDenied
		}
		var fix *model.FixError
		var taken *store.SteerTakenError
		if errors.As(err, &fix) {
			e.Fix = fix.Fix
		} else if errors.As(err, &taken) {
			e.Fix = "cancel turn " + taken.To + " to stop the work"
		}
		return e
	case errors.Is(err, model.ErrLimit):
		return &Error{Code: CodeLimitExceeded, Message: err.Error()}
	case errors.Is(err, model.ErrHasChildren):
		return &Error{Code: CodeHasChildren, Message: err.Error(), Fix: "delete the whole tree"}
	case errors.Is(err, store.ErrNoWriteLock):
		return &Error{Code: CodeUnavailable, Message: store.ErrNoWriteLock.Error(),
			Fix: "open the file with _txlock=immediate and a busy_timeout in every program that writes to it, and run the whole transaction again"}
	case errors.Is(err, inbox.ErrNotInTime), errors.Is(err, inbox.ErrStopping):
		return &Error{Code: CodeUnavailable, Message: err.Error(), Fix: "submit it again"}
	case errors.Is(err, inbox.ErrUnknown):
		log.WarnContext(ctx, "a submit could not be withdrawn, so it may still become a turn", "op", op, "err", err)
		return &Error{Code: CodeUnavailable, Message: inbox.ErrUnknown.Error(),
			Fix: "submit it again with the same key; without a key it can run twice"}
	case errors.Is(err, store.ErrThreadsLocked), errors.Is(err, store.ErrNoConnection):
		log.WarnContext(ctx, "a write had to wait for too long and was given up", "op", op, "err", err)
		e := &Error{Code: CodeUnavailable, Message: store.ErrThreadsLocked.Error(), Fix: "try again"}
		if errors.Is(err, store.ErrNoConnection) {
			e.Message = store.ErrNoConnection.Error()
		}
		return e
	case errors.Is(err, model.ErrUnavailable):
		log.WarnContext(ctx, "the database is not available", "op", op, "err", err)
		return &Error{Code: CodeUnavailable, Message: "botcore can't reach its database right now"}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return &Error{Code: CodeUnavailable, Message: "the call was cut short"}
	default:
		log.ErrorContext(ctx, "internal error", "op", op, "err", err)
		return internalError()
	}
}

func internalError() *Error {
	return &Error{Code: CodeInternal, Message: "botcore failed; the detail is in its log"}
}
