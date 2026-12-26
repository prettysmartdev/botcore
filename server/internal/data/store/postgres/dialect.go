package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// dialect has Postgres's words for the operations that both stores share.
var dialect = ops.New(ops.Dialect{
	Now:      `clock_timestamp()`,
	Began:    `statement_timestamp()`,
	In:       `= ANY (%s::text[]::uuid[])`,
	Rows:     `SELECT unnest(%s::text[]::uuid[]) AS id`,
	Lock:     `FOR UPDATE OF %s`,
	IsUnique: isUnique,
	Err:      dbErr,
	StepAge: `SELECT (extract(epoch FROM clock_timestamp() - created_at) * 1000000)::bigint
		FROM steps WHERE turn_id = $1 AND key = $2`,
	Extend: `UPDATE threads SET lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond' WHERE id = $1`,
	MarkCancelled: []string{`WITH marked AS (
			UPDATE turns SET cancel_requested = true
			WHERE thread_id = ANY ($1::text[]::uuid[]) AND ` + ops.OpenTurn + `
			  AND ($2::text IS NULL OR id = $2::text::uuid)
			RETURNING id, thread_id, n, status, coalesce(trace_context, '') AS trace
		), signalled AS (
			INSERT INTO signals (thread_id, turn_id, kind)
			SELECT thread_id, id, 'cancel' FROM marked m
			WHERE NOT EXISTS (SELECT FROM signals s WHERE s.turn_id = m.id AND s.kind = 'cancel')
		), unsteered AS (
			UPDATE signals SET cancelled = true
			WHERE thread_id = ANY ($1::text[]::uuid[]) AND kind = 'steer' AND used_at IS NULL AND $2::text IS NULL
		), woken AS (
			UPDATE threads SET settle = true, ` + makeReady + `
			WHERE id IN (SELECT thread_id FROM marked)
			RETURNING id, tenant, owner, coalesce(lease_until > clock_timestamp(), false) AS live
		)
		SELECT w.id::text, w.tenant, coalesce(w.owner, ''), m.id::text, m.trace, w.live AND m.status = 'running'
		FROM woken w JOIN marked m ON m.thread_id = w.id
		ORDER BY w.id, m.n`},
	LeaveDeletions: `INSERT INTO deletions (thread_id, runtime, tenant, scope, refs, sent_until)
		SELECT t.id, t.runtime, t.tenant, t.scope,
			coalesce((SELECT jsonb_object_agg(d.key, jsonb_build_object('value', d.value, 'seq', 0))
				FROM bots b, jsonb_each_text(b.refs) d WHERE b.name = t.bot_name AND b.version = t.bot_version), '{}')
			|| coalesce((SELECT jsonb_object_agg(r.key, jsonb_build_object('value', r.value, 'seq', r.seq))
				FROM refs r WHERE r.thread_id = t.id), '{}'),
			t.lease_until -- null without an owner
		FROM threads t WHERE t.id = ANY ($1::text[]::uuid[])
		ORDER BY t.depth DESC, t.id`,
})

// isUnique implements ops.Dialect.IsUnique.
func isUnique(err error, index string) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505" && pg.ConstraintName == index
}

// conn is a pool, a connection or a transaction that an operation reads from.
type conn struct{ q querier }

var (
	_ ops.Reader = conn{}
	_ ops.Tx     = (*txn)(nil)
)

func (s *Store) reader() conn { return conn{s.pool} }

// Dialect implements ops.Reader.
func (c conn) Dialect() *ops.Dialect { return dialect }

// Get implements ops.Reader.
func (c conn) Get(ctx context.Context, dst []any, query string, args ...any) error {
	args, err := bind(args)
	if err != nil {
		return err
	}
	return noRow(c.q.QueryRow(ctx, query, args...).Scan(scans(dst)...))
}

// Each implements ops.Reader.
func (c conn) Each(ctx context.Context, dst []any, fn func(), query string, args ...any) error {
	args, err := bind(args)
	if err != nil {
		return err
	}
	rows, err := c.q.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	_, err = pgx.ForEachRow(rows, scans(dst), func() error { fn(); return nil })
	return err
}

// Dialect implements ops.Reader.
func (t *txn) Dialect() *ops.Dialect { return dialect }

// Did implements ops.Tx.
func (t *txn) Did() *store.Committed { return &t.did }

// Get implements ops.Reader.
func (t *txn) Get(ctx context.Context, dst []any, query string, args ...any) error {
	return t.note(conn{t.Tx}.Get(ctx, dst, query, args...))
}

// Each implements ops.Reader.
func (t *txn) Each(ctx context.Context, dst []any, fn func(), query string, args ...any) error {
	return t.note(conn{t.Tx}.Each(ctx, dst, fn, query, args...))
}

// Do implements ops.Tx.
func (t *txn) Do(ctx context.Context, query string, args ...any) (int64, error) {
	args, err := bind(args)
	if err != nil {
		return 0, t.note(err)
	}
	tag, err := t.Exec(ctx, query, args...)
	return tag.RowsAffected(), err
}

// All implements ops.Tx.
func (t *txn) All(ctx context.Context, stmts ...ops.Stmt) error {
	var batch pgx.Batch
	for _, s := range stmts {
		args, err := bind(s.Args)
		if err != nil {
			return t.note(err)
		}
		if q := batch.Queue(s.Query, args...); s.Dst != nil {
			q.QueryRow(func(row pgx.Row) error { return noRow(row.Scan(scans(s.Dst)...)) })
		}
	}
	return t.SendBatch(ctx, &batch).Close()
}

// note keeps the first error of a value that was refused before it got to the
// database. Then the transaction fails, as it does if the database refuses one.
func (t *txn) note(err error) error {
	var r *refusedValueError
	if t.refused == nil && errors.As(err, &r) {
		t.refused = err
	}
	return err
}

// refusedValueError is why a value was not sent to the database.
type refusedValueError struct{ error }

func (e *refusedValueError) Unwrap() error { return e.error }

func noRow(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ops.ErrNoRow
	}
	return err
}

// bind makes the arguments of an operation ready for pgx, which passes what is
// neither a number nor a text as JSON where the statement has JSON.
func bind(args []any) ([]any, error) {
	out := make([]any, len(args))
	for i, a := range args {
		switch a := a.(type) {
		case ops.Ident:
			if isID(string(a)) {
				out[i] = string(a)
			} // else null, which is no row's id; Postgres has a syntax error for it
		case ops.Key:
			out[i] = string(a)
		case ops.Optional:
			if a != "" {
				out[i] = string(a)
			}
		case json.RawMessage:
			if len(a) == 0 {
				continue
			}
			if err := model.CheckJSON(a); err != nil {
				return nil, &refusedValueError{err}
			}
			out[i] = string(a)
		default:
			out[i] = a
		}
	}
	return out, nil
}

// scans is where pgx scans a row to. It reads JSON itself.
func scans(dst []any) []any {
	out := make([]any, len(dst))
	for i, d := range dst {
		out[i] = d
		if j, ok := d.(ops.JSON); ok {
			out[i] = j.To
			if raw, ok := j.To.(*json.RawMessage); ok {
				out[i] = (*[]byte)(raw)
			}
		}
	}
	return out
}
