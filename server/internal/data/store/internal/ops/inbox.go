package ops

import (
	"context"
	"errors"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

var submittedTurn = SQL(`SELECT ` + turnCols + ` FROM turns WHERE id = coalesce(
	(SELECT id FROM turns WHERE thread_id = $1 AND key = $2),
	(SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2 AND key <> ''))`)

// Submitted finds what an earlier submit with the key stored, in one statement: a
// steer signal can become a turn at any time, and is found as that turn then.
func Submitted(ctx context.Context, r Reader, thread, key string) (out store.Submitted, seen bool, err error) {
	out.Turn, err = readTurn(ctx, r, submittedTurn, thread, key)
	if errors.Is(err, ErrNoRow) {
		return store.Submitted{}, false, nil
	}
	out.Steered = out.Turn.Key != key
	return out, err == nil, err
}
