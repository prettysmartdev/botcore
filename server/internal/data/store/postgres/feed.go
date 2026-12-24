package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// The feed is in the order of positions, which follow transaction ids. What
// is before the horizon is fixed: every transaction with a lower id has ended,
// and what it stored is visible to the statement that computed the horizon.
//
// Another cluster counts transactions from somewhere else. So a database that
// was moved gives no page until RaiseGeneration, whatever the ids are by then.
// Events can be stored meanwhile: raising makes every cursor an old one, and
// what comes after it has higher positions than all that is there.
//
// Postgres counts every transaction in the whole cluster that has written
// something or taken a row lock, those of other databases too. So one that
// stays open holds the feeds up, whatever it does.

// feedPage is a statement that reads a page. from gives the rows, as a query
// of eventCols that ends with ORDER BY and LIMIT and may use h.horizon. The
// limit is written into the statement at :limit, because the planner reads the
// whole log if it doesn't know how small it is.
func feedPage(from string) string {
	return `WITH h AS MATERIALIZED (
			SELECT generation, pg_snapshot_xmin(pg_current_snapshot())::text::bigint + pos_offset AS horizon,
				pg_snapshot_xmax(pg_current_snapshot())::text::bigint + pos_offset AS newest, deletes,
				cluster <> botcore_cluster() AS moved
			FROM feed
		)
		SELECT h.generation, h.horizon, h.newest, h.moved, h.deletes, coalesce((SELECT max(pos) FROM events), 0) AS last,
			coalesce(e.pos, 0), coalesce(e.thread_id::text, ''), coalesce(e.seq, 0), coalesce(e.turn_id::text, ''),
			coalesce(e.step_key, ''), coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, 'epoch'),
			coalesce(e.scope, ''), coalesce(e.root, ''), coalesce(e.covered, false)
		FROM h LEFT JOIN LATERAL (` + from + `) e ON true
		ORDER BY e.pos, e.thread_id, e.seq`
}

// eventCols are what feedPage takes from an event e of a thread t. covered is
// an expression that says whether the event is one of those asked for.
func eventCols(covered string) string {
	return `e.pos, e.thread_id, e.seq, e.turn_id, e.step_key, e.type, e.id, e.created_at, t.scope, t.root_id::text AS root,
		` + covered + ` AS covered, CASE WHEN ` + covered + ` THEN e.data END AS data`
}

const (
	afterPosition = `(e.pos, e.thread_id, e.seq) > ($1::bigint, $2::uuid, $3::bigint) AND e.pos < h.horizon`
	feedOrder     = `ORDER BY e.pos, e.thread_id, e.seq LIMIT :limit`
)

var (
	tailPage = feedPage(`SELECT ` + eventCols(`true`) + ` FROM (
			SELECT * FROM events e WHERE ` + afterPosition + ` ` + feedOrder + `
		) e JOIN threads t ON t.id = e.thread_id`)

	// The limit is on the tenant's events, so a scope with few of them in a
	// tenant with many costs no more per page than any other.
	// $5 and $6 are a model.Scope's PathRange, compared byte by byte.
	scopePage = feedPage(`SELECT ` + eventCols(`t.scope ~>=~ $5::text AND t.scope ~<~ $6::text`) + ` FROM (
			SELECT * FROM events e WHERE e.tenant = $4::text AND ` + afterPosition + ` ` + feedOrder + `
		) e JOIN threads t ON t.id = e.thread_id`)

	// Each thread is read on its own along its log. Where the reader stopped
	// in that thread, that is known without looking.
	threadsPage = feedPage(`SELECT ` + eventCols(`true`) + ` FROM threads t CROSS JOIN LATERAL (
			SELECT * FROM events e WHERE e.thread_id = t.id AND ` + afterPosition + `
				AND e.seq > CASE WHEN t.id = $2::uuid THEN $3::bigint ELSE 0 END
			ORDER BY e.seq LIMIT :limit
		) e
		WHERE (t.id = ANY ($4::text[]::uuid[]) OR t.root_id = ANY ($5::text[]::uuid[])) AND t.log_pos >= $1::bigint
		` + feedOrder)
)

// noThread is the thread of a position between two transactions. It comes
// before every other id.
const noThread = "00000000-0000-0000-0000-000000000000"

func (s *Store) page(ctx context.Context, query string, after model.Position, limit int, args ...any) (store.Page, error) {
	thread := after.Thread
	if thread == "" {
		thread = noThread
	}
	query = strings.ReplaceAll(query, ":limit", strconv.Itoa(max(limit, 0)))
	pool, err := s.feeds()
	if err != nil {
		return store.Page{}, err
	}
	rows, err := pool.Query(ctx, query, append([]any{after.N, thread, after.Seq}, args...)...)
	if err != nil {
		return store.Page{}, dbErr(ctx, err)
	}
	var p store.Page
	var newest, last int64
	var e store.Fed
	var data []byte
	var scope string
	var moved, covered bool
	read := 0
	if _, err := pgx.ForEachRow(rows, []any{&p.Generation, &p.End.N, &newest, &moved, &p.Deletes, &last, &e.At.N, &e.At.Thread, &e.At.Seq, &e.TurnID,
		&e.StepKey, &e.Type, &e.ID, &data, &e.Time, &scope, &e.Root, &covered}, func() error {
		if e.At.Seq == 0 {
			return nil // the page is empty
		}
		read++
		p.To = e.At
		if covered {
			e.ThreadID, e.Seq, e.Data, e.Scope = e.At.Thread, e.At.Seq, slices.Clone(data), model.ParseScope(scope)
			p.Events = append(p.Events, e)
		}
		return nil
	}); err != nil {
		return store.Page{}, dbErr(ctx, err)
	}
	if last >= newest && !moved {
		// The cluster has no name that could be read, or says the old one. New
		// transactions will come past these events, so it has to be written down.
		moved = true
		if _, err := pool.Exec(ctx, `UPDATE feed SET cluster = 'another' WHERE generation = $1`, p.Generation); err != nil {
			return store.Page{}, dbErr(ctx, err)
		}
	}
	if moved {
		return store.Page{}, &model.FixError{
			Err: errors.New("the database was moved to another Postgres cluster, where the places in its log mean nothing"),
			Fix: "run \"botcore generation raise\" on this database once"}
	}
	p.Stored = model.Position{N: max(last+1, p.End.N)}
	p.More = limit > 0 && read >= limit
	if !p.More {
		p.To = p.End
		p.Waiting = last >= p.End.N
	}
	return p, nil
}

// Tail implements store.Feeds.
func (s *Store) Tail(ctx context.Context, after model.Position, limit int) (store.Page, error) {
	return s.page(ctx, tailPage, after, limit)
}

// Feed implements store.Feeds. The parts of a selector are read in a
// statement each, because each has an index of its own.
func (s *Store) Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (store.Page, error) {
	threads, trees, scopes := store.SplitSelector(sel)
	isNot := func(id string) bool { return !isID(id) }
	threads, trees = slices.DeleteFunc(threads, isNot), slices.DeleteFunc(trees, isNot)
	var pages []store.Page
	if len(threads)+len(trees) > 0 || len(scopes) == 0 {
		p, err := s.page(ctx, threadsPage, after, limit, threads, trees)
		if err != nil {
			return store.Page{}, err
		}
		pages = append(pages, p)
	}
	for _, scope := range scopes {
		from, to := scope.PathRange()
		p, err := s.page(ctx, scopePage, after, limit, scope.Tenant(), from, to)
		if err != nil {
			return store.Page{}, err
		}
		pages = append(pages, p)
	}
	return store.MergePages(pages), nil
}

// RaiseGeneration implements store.Feeds.
func (s *Store) RaiseGeneration(ctx context.Context) (int64, error) {
	var generation int64
	err := s.inTx(ctx, func(t *txn) error {
		// Wait for the transactions that store events, and keep others from
		// it: a position made with the old offset must not appear later.
		if _, err := t.Exec(ctx, `LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		return t.QueryRow(ctx, `UPDATE feed SET
				cluster = botcore_cluster(),
				generation = greatest(generation + 1, extract(epoch FROM clock_timestamp())::bigint),
				pos_offset = greatest(pos_offset, coalesce((SELECT max(pos) FROM events), 0) + 1 - pg_current_xact_id()::text::bigint)
			RETURNING generation`).Scan(&generation)
	})
	return generation, err
}

// Threads implements store.Store.
func (s *Store) Threads(ctx context.Context, ids []string) ([]model.Thread, error) {
	known := make([]string, 0, len(ids))
	for _, id := range ids {
		if isID(id) {
			known = append(known, id)
		}
	}
	rows, err := s.pool.Query(ctx, `SELECT `+threadCols+` FROM threads WHERE id = ANY ($1::text[]::uuid[])`, known)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Thread, error) { return scanThread(row) })
	return out, dbErr(ctx, err)
}

// TextStep implements store.Store.
func (s *Store) TextStep(ctx context.Context, l model.Lease, turn, key string) (model.Thread, int, error) {
	if !isID(l.Thread) {
		return model.Thread{}, 0, leaseLost(l)
	}
	var th model.Thread
	var scope string
	var attempt int
	err := s.pool.QueryRow(ctx, `SELECT t.id::text, t.scope, t.root_id::text, coalesce((
			SELECT s.attempts FROM steps s JOIN turns u ON u.id = s.turn_id
			WHERE u.id::text = $4 AND u.thread_id = t.id AND u.status = 'running' AND s.key = $5 AND s.state = 'begun' AND s.epoch = $2), 0)
		FROM threads t WHERE t.id = $1 AND t.epoch = $2 AND t.owner = $3`,
		l.Thread, l.Epoch, l.Owner, turn, key).Scan(&th.ID, &scope, &th.RootID, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Thread{}, 0, leaseLost(l)
	}
	if err != nil {
		return model.Thread{}, 0, dbErr(ctx, err)
	}
	if attempt == 0 {
		return model.Thread{}, 0, fmt.Errorf("%w: text belongs to a step that has begun and not finished, in a running turn", model.ErrInvalid)
	}
	th.Scope = model.ParseScope(scope)
	return th, attempt, nil
}
