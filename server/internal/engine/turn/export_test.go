package turn

import (
	"context"
	"log/slog"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// EarlyWaiting is how many pieces of early text wait for the next query.
func (t *Turns) EarlyWaiting() int { return t.early.length() }

func (c *checks) length() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiting)
}

// MostWaiting is how many may.
const MostWaiting = checksAtOnce

// EarlyChecks are the checks of early text alone, with a store that only answers
// them.
func EarlyChecks(ask func(context.Context, []store.TextKey) ([]store.TextState, error)) (check func(context.Context, store.TextKey) (store.TextState, error), waiting func() int) {
	c := &checks{ask: ask, log: slog.New(slog.DiscardHandler)}
	return c.check, c.length
}
