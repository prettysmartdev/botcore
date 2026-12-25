package core

// Code says what kind of failure an Error is. The set is the same in every
// botcore SDK.
type Code string

// The codes botcore sends, and CodeCancelled, which only the SDK uses.
const (
	CodeLeaseLost          Code = "lease_lost"
	CodeParked             Code = "parked"
	CodeBusy               Code = "busy"
	CodeDenied             Code = "denied"
	CodeNotFound           Code = "not_found"
	CodeUnsupportedVersion Code = "unsupported_version"
	CodeOutcomeUnknown     Code = "outcome_unknown"
	CodeInvalid            Code = "invalid"
	CodeLimitExceeded      Code = "limit_exceeded"
	CodeHasChildren        Code = "has_children"
	CodeInternal           Code = "internal"
	CodeUnavailable        Code = "unavailable"
	CodeCancelled          Code = "cancelled"
)

// Error is a failure botcore reports. Compare it with errors.Is and one of the
// Err values below: two Errors match when their codes do, whatever their
// messages say.
type Error struct {
	Code    Code
	Message string
	// Fix is what the caller can do about it. It is empty when there is
	// nothing to suggest.
	Fix string
}

// Error returns the message, followed by the fix if there is one.
func (e *Error) Error() string {
	s := e.Message
	if s == "" {
		s = string(e.Code)
	}
	if e.Fix != "" {
		s += " (" + e.Fix + ")"
	}
	return s
}

// Is reports whether target is an Error with the same code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}

// One value per code, to compare with errors.Is.
var (
	// ErrLeaseLost: the runner no longer owns the thread. Another owner has
	// it, or it was deleted.
	ErrLeaseLost = &Error{Code: CodeLeaseLost, Message: "the lease on the thread is lost"}
	// ErrParked: the turn is parked, and will run again when what it waits for
	// has arrived. A runtime returns this from RunTurn unchanged.
	ErrParked = &Error{Code: CodeParked, Message: "the turn is parked"}
	// ErrBusy: a queue or tenant limit is reached. Try again later.
	ErrBusy = &Error{Code: CodeBusy, Message: "busy"}
	// ErrDenied: the token is missing or wrong, or doesn't allow the call.
	ErrDenied = &Error{Code: CodeDenied, Message: "denied"}
	// ErrNotFound: there is no such thread, turn or question.
	ErrNotFound = &Error{Code: CodeNotFound, Message: "not found"}
	// ErrUnsupportedVersion: botcore doesn't speak this SDK's protocol version.
	ErrUnsupportedVersion = &Error{Code: CodeUnsupportedVersion, Message: "unsupported protocol version"}
	// ErrOutcomeUnknown: a Once step began and never reported back, so nobody
	// knows whether its work was done.
	ErrOutcomeUnknown = &Error{Code: CodeOutcomeUnknown, Message: "the step's outcome is unknown"}
	// ErrInvalid: the request itself is wrong and a retry won't help.
	ErrInvalid = &Error{Code: CodeInvalid, Message: "invalid request"}
	// ErrLimitExceeded: a tree limit is reached. A spawn that got this gets it
	// again under the same key, and can pass under a new one.
	ErrLimitExceeded = &Error{Code: CodeLimitExceeded, Message: "limit exceeded"}
	// ErrHasChildren: a thread with children can only be deleted as a tree.
	ErrHasChildren = &Error{Code: CodeHasChildren, Message: "the thread has children"}
	// ErrInternal: botcore failed. The detail is in its log.
	ErrInternal = &Error{Code: CodeInternal, Message: "internal error"}
	// ErrUnavailable: botcore was reached, but can't do its work right now, for
	// example because it can't reach its database. Try again later. It isn't
	// known whether the call took effect.
	ErrUnavailable = &Error{Code: CodeUnavailable, Message: "unavailable"}
	// ErrCancelled: the turn was cancelled. It is the cause of the turn's
	// context when that happens.
	ErrCancelled = &Error{Code: CodeCancelled, Message: "the turn was cancelled"}
)
