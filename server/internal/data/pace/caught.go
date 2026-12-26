package pace

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
)

// ErrCaught is the error of a mistake that Caught has logged already.
var ErrCaught = errors.New("a mistake in botcore")

// Caught runs fn, and is for what goes on beside the calls: one thread, job or
// look must not end the server for all others. If fn panics, that is ErrCaught, and
// one line in the log says so, with doing, the stack and about, such as the thread.
// Whoever calls it treats that as any other failure of fn.
//
// What fn has locked or taken by then it has to give back in a defer.
func Caught(log *slog.Logger, doing string, fn func() error, about ...any) (err error) {
	defer func() {
		if p := recover(); p != nil {
			// It doesn't wrap p, which could look like an error that a caller expects.
			err = fmt.Errorf("%w: %v", ErrCaught, p)
			log.With(about...).Error("a mistake in botcore was caught, and the rest goes on", "doing", doing, "err", err, "stack", string(debug.Stack()))
		}
	}()
	return fn()
}
