package sqlite

import (
	"context"
	"encoding/json"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// turnsQuery reads up to $4 turns of the thread $1 with the numbers $2 down to $3
// through the unique index on (thread_id, n), and of each up to $6 steps after the
// key $5 through the primary key of steps, as one JSON value. A thread without a
// turn is a row with nulls.
const turnsQuery = `SELECT coalesce(turns.id, ''), coalesce(turns.n, 0), coalesce(turns.status, ''), coalesce(turns.attempts, 0),
		coalesce(turns.runtime_version, ''),
		coalesce(turns.` + openTurn + ` AND EXISTS (SELECT 1 FROM steps WHERE turn_id = turns.id AND kind = 'ask' AND state = 'begun'
			AND NOT EXISTS (SELECT 1 FROM signals WHERE turn_id = steps.turn_id AND key = steps.key AND kind = 'answer')), 0),
		coalesce(turns.created_at, 0), coalesce(turns.started_at, 0), coalesce(turns.ended_at, 0),
		(SELECT json_group_array(json_object('key', key, 'effect', effect, 'state', state, 'attempts', attempts, 'at', created_at))
			FROM (SELECT key, effect, state, attempts, created_at FROM steps WHERE turn_id = turns.id AND key > $5 ORDER BY key LIMIT $6))
	FROM threads LEFT JOIN turns ON turns.thread_id = threads.id AND turns.n <= $2 AND turns.n >= $3
	WHERE threads.id = $1 ORDER BY turns.n DESC LIMIT $4`

// ListTurns implements store.Store. It is one statement, so that a turn and its
// steps are of the same moment.
func (s *Store) ListTurns(ctx context.Context, thread string, after store.TurnPlace, limit, steps int) (page store.TurnPage, err error) {
	newest, oldest := after.Span()
	var found []model.TurnSummary
	var t model.TurnSummary
	var created, started, ended int64
	var raw json.RawMessage
	var bad error
	there, size := false, 0
	err = s.reader().some(ctx, []any{&t.ID, &t.N, &t.Status, &t.Attempts, &t.RuntimeVersion, &t.QuestionOpen,
		&created, &started, &ended, ops.JSON{To: &raw}}, func() bool {
		if there = true; t.ID == "" {
			return false
		}
		full := size > store.KeyBytes // then this turn only says that more follow
		one := t
		one.CreatedAt = time.UnixMicro(created)
		if started != 0 {
			one.StartedAt = time.UnixMicro(started)
		}
		if ended != 0 {
			one.EndedAt = time.UnixMicro(ended)
		}
		var rows []struct {
			Key      string          `json:"key"`
			Effect   model.Effect    `json:"effect"`
			State    model.StepState `json:"state"`
			Attempts int             `json:"attempts"`
			At       int64           `json:"at"`
		}
		if err := json.Unmarshal(raw, &rows); err != nil {
			bad = err
		}
		for _, r := range rows {
			if size > store.KeyBytes {
				break
			}
			size += len(r.Key)
			one.Steps = append(one.Steps, model.StepSummary{Key: r.Key, Effect: r.Effect, Attempts: r.Attempts, BeganAt: time.UnixMicro(r.At),
				Status: model.StatusOfStep(r.State, r.Effect, one.Status)})
		}
		found = append(found, one)
		return !full && bad == nil
	}, turnsQuery, ops.Ident(thread), newest, oldest, limit+1, after.Step, steps+1)
	if err == nil {
		err = bad
	}
	if err != nil {
		return page, dbErr(ctx, err)
	}
	if !there {
		return page, ops.NotFound("thread", thread)
	}
	return store.PageOfTurns(found, limit, steps), nil
}
