package command

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
)

const (
	awaitAgain = time.Second
	// awaitTry is how long one try may take. The first packets of a new pod can be
	// dropped rather than refused, and then a new connection is sooner there.
	awaitTry = 5 * time.Second
)

// AwaitDatabase waits until the database answers, and for as long as wait at most. It
// calls waiting once, if the first try fails. The error is an ErrUnreachable if the time
// is over. It is nil if the database says anything at all, also if that is a no, such as
// to the password: whoever uses it next hears that. It changes nothing.
func AwaitDatabase(ctx context.Context, cfg config.Config, wait time.Duration, waiting func(error)) error {
	if wait <= 0 {
		return nil
	}
	end := time.Now().Add(wait)
	for first := true; ; first = false {
		try, cancel := context.WithTimeout(ctx, min(awaitTry, time.Until(end)))
		_, _, err := database.Inspect(try, cfg.DatabaseURL)
		if err != nil && try.Err() != nil && !errors.Is(err, ErrUnreachable) {
			err = fmt.Errorf("%w: it doesn't answer", ErrUnreachable)
		}
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !errors.Is(err, ErrUnreachable) {
			return nil
		}
		if time.Until(end) <= awaitAgain {
			return withFix(err)
		}
		if first && waiting != nil {
			waiting(err)
		}
		if !pace.Sleep(ctx, awaitAgain) {
			return ctx.Err()
		}
	}
}
