package pace

import (
	"fmt"
	"log/slog"
	"runtime/debug"
)

// Caught runs fn, and is for what goes on beside the calls: one thread, job or
// look must not end the server for all others. If fn panics, that is an error, and
// one line in the log says so, with doing, the stack and about, such as the thread.
// Whoever calls it treats that as any other failure of fn.
//
// What fn has locked or taken by then it has to give back in a defer.
func Caught(log *slog.Logger, doing string, fn func() error, about ...any) (err error) {
	defer func() {
		if p := recover(); p != nil {
			// Not as an error that it wraps: this is never what a caller expects.
			err = fmt.Errorf("a mistake in botcore: %v", p)
			log.With(about...).Error("a mistake in botcore was caught, and the rest goes on", "doing", doing, "err", err, "stack", string(debug.Stack()))
		}
	}()
	return fn()
}
