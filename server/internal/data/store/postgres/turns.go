package postgres

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// turnsQuery reads up to $4 turns of the thread $1 with the numbers $2 down to $3
// through the unique index on (thread_id, n), and of each up to $6 steps after the
// key $5 through the primary key of steps. A thread without a turn, and a turn
// without a step, is a row with nulls. A step is without its key once those before it
// have more than $7 bytes: the page ends before it, and nobody needs it sent.
const turnsQuery = `SELECT u.id::text, u.n, u.status, u.attempts, u.runtime_version, u.question,
		u.created_at, u.started_at, u.ended_at,
		CASE WHEN coalesce(sum(octet_length(s.key)) OVER (ORDER BY u.n DESC, s.key ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) <= $7 THEN s.key END,
		s.effect, s.state, s.attempts, s.created_at
	FROM threads
	LEFT JOIN LATERAL (
		SELECT id, n, status, attempts, runtime_version, created_at, started_at, ended_at,
			` + openTurn + ` AND EXISTS (SELECT FROM steps WHERE turn_id = turns.id AND kind = 'ask' AND state = 'begun'
			AND NOT EXISTS (SELECT FROM signals WHERE turn_id = steps.turn_id AND key = steps.key AND kind = 'answer')) AS question
		FROM turns WHERE thread_id = threads.id AND n <= $2 AND n >= $3 ORDER BY n DESC LIMIT $4
	) u ON true
	LEFT JOIN LATERAL (
		SELECT key, effect, state, attempts, created_at FROM steps WHERE turn_id = u.id AND key > $5 ORDER BY key LIMIT $6
	) s ON true
	WHERE threads.id = $1 ORDER BY u.n DESC, s.key`

// ListTurns implements store.Store. It is one statement, so that a turn and its
// steps are of the same moment.
func (s *Store) ListTurns(ctx context.Context, thread string, after store.TurnPlace, limit, steps int) (page store.TurnPage, err error) {
	if !isID(thread) {
		return page, ops.NotFound("thread", thread)
	}
	newest, oldest := after.Span()
	rows, err := s.pool.Query(ctx, turnsQuery, thread, newest, oldest, limit+1, after.Step, steps+1, store.KeyBytes)
	if err != nil {
		return page, dbErr(ctx, err)
	}
	defer rows.Close()
	var found []model.TurnSummary
	there := false
	for rows.Next() {
		there = true
		var id, status, version, key, state *string
		var n *int64
		var attempts, tries, effect *int
		var question *bool
		var created, started, ended, began *time.Time
		if err := rows.Scan(&id, &n, &status, &attempts, &version, &question, &created, &started, &ended,
			&key, &effect, &state, &tries, &began); err != nil {
			return page, dbErr(ctx, err)
		}
		if id == nil {
			continue
		}
		if len(found) == 0 || found[len(found)-1].N != *n {
			t := model.TurnSummary{ID: *id, N: *n, Status: model.TurnStatus(*status), Attempts: *attempts, RuntimeVersion: *version,
				QuestionOpen: *question, CreatedAt: *created}
			if started != nil {
				t.StartedAt = *started
			}
			if ended != nil {
				t.EndedAt = *ended
			}
			found = append(found, t)
		}
		if key != nil {
			t := &found[len(found)-1]
			t.Steps = append(t.Steps, model.StepSummary{Key: *key, Effect: model.Effect(*effect), Attempts: *tries, BeganAt: *began,
				Status: model.StatusOfStep(model.StepState(*state), model.Effect(*effect), t.Status)})
		}
	}
	if err := rows.Err(); err != nil {
		return page, dbErr(ctx, err)
	}
	if !there {
		return page, ops.NotFound("thread", thread)
	}
	return store.PageOfTurns(found, limit, steps), nil
}
