package ops

import (
	"context"
	"errors"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

var cancelRows = SQL(`UPDATE inbox SET cancel_requested = TRUE WHERE thread_id {in $1} AND ` + Waits)

// CancelThreads asks for the cancel of all that the threads have to do. What still
// waits in the inbox is marked, and cancelled when it is decided, however much that
// is. The caller has the threads locked.
func CancelThreads(ctx context.Context, t Tx, ids []string) ([]store.RunningTurn, error) {
	running, err := MarkCancelled(ctx, t, ids, "")
	if err != nil {
		return nil, err
	}
	_, err = do(ctx, t, cancelRows, ids)
	return running, err
}

var (
	cancelRow = SQL(`UPDATE inbox SET cancel_requested = TRUE WHERE id = $1 AND ` + Waits)
	// The turn that has the input: itself, or if it was a repeat, that one.
	turnOfInput = SQL(`SELECT CAST(coalesce((SELECT id FROM turns WHERE id = $1), (SELECT turn_id FROM inbox WHERE id = $1), $1) AS text)`)
)

// CancelInput asks for the cancel of the input that was submitted with the id,
// wherever it is: in the inbox, with a turn that takes steer, or in a turn. The caller
// has the thread locked.
func CancelInput(ctx context.Context, t Tx, thread, id string) ([]store.RunningTurn, error) {
	if steer, err := cancelSteer(ctx, t, id); err != nil || steer {
		return nil, err
	}
	if n, err := do(ctx, t, cancelRow, id); err != nil || n > 0 {
		return nil, err
	}
	var turn string
	if err := get(ctx, t, []any{&turn}, turnOfInput, id); err != nil {
		return nil, err
	}
	return MarkCancelled(ctx, t, []string{thread}, turn)
}

var (
	// The signal that has the input of the turn $1, if that went to a running turn as
	// steer: its own, or if it was a repeat, the first.
	steerOfTurn = SQL(`SELECT s.id, CAST(s.turn_id AS text), s.used_at IS NOT NULL FROM signals s
		WHERE s.id = (SELECT coalesce((SELECT id FROM signals WHERE submit_id = $1),
			(SELECT f.id FROM inbox i JOIN signals f ON f.thread_id = i.thread_id AND f.kind = 'steer' AND f.key = i.key AND f.turn_id = i.turn_id
				WHERE i.id = $1)))
			AND NOT EXISTS (SELECT 1 FROM turns WHERE id = $1)`)
	cancelSignal = SQL(`UPDATE signals SET cancelled = TRUE WHERE id = $1`)
)

// cancelSteer cancels the input of the turn, if that went to a running turn as steer.
// It is false if it did not, or has its own turn since. The caller has the thread
// locked.
func cancelSteer(ctx context.Context, t Tx, turn string) (bool, error) {
	var signal int64
	var to string
	var taken bool
	err := get(ctx, t, []any{&signal, &to, &taken}, steerOfTurn, turn)
	if errors.Is(err, ErrNoRow) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if taken {
		return false, &store.SteerTakenError{Turn: turn, To: to}
	}
	_, err = do(ctx, t, cancelSignal, signal)
	return true, err
}
