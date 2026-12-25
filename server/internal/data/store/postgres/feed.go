package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype/zeronull"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// The feed is in the order of positions, which follow transaction ids. What
// is before the horizon is fixed: every transaction that stored events there, or
// still could, has ended, and what it stored is visible to the page. See
// horizonQuery.
//
// Another cluster counts transactions from somewhere else. So a database that
// was moved gives no page until RaiseGeneration, whatever the ids are by then.
// Events can be stored meanwhile: raising makes every cursor an old one, and
// what comes after it has higher positions than all that is there. In the same
// cluster but another history, such as that of a promoted standby, the first to
// read raises it.

// lockFeed takes the feed's lock, which no other botcore waits for, before
// anything can give the transaction an id. The database refuses events from one
// that didn't do that. It lasts until the transaction ends, so a pooler can sit
// in between.
var lockFeed = fmt.Sprintf(`SELECT pg_advisory_xact_lock_shared(%d, 'events'::regclass::oid::int),
	set_config('botcore.feed', CASE WHEN pg_current_xact_id_if_assigned() IS NULL THEN 'locked' ELSE 'late' END, true)`, schema.FeedLock)

// limitLocks makes a transaction give up a statement that locks threads after a
// while. A limit on waiting for a lock would count for each thread anew.
// botcore.statement_timeout keeps what the transaction had before.
func limitLocks(d time.Duration) string {
	return fmt.Sprintf(`SELECT set_config('botcore.statement_timeout', current_setting('statement_timeout'), true);
	SELECT set_config('statement_timeout', '%d', true)`, max(d.Milliseconds(), 1))
}

// begins are the messages that begin transactions. Each is one message, and
// costs no round trip more than BEGIN does.
type begins struct {
	plain string
	feed  string // may store events
}

// newBegins makes them with the limits that the server puts on a transaction.
// They are set for the transaction and not for the session, because a pooler
// would refuse them at the start of a session or give them to others.
func newBegins(idle, lock time.Duration) begins {
	plain := fmt.Sprintf(`BEGIN ISOLATION LEVEL READ COMMITTED;
	SET LOCAL idle_in_transaction_session_timeout = %d;
	SET LOCAL lock_timeout = %d`, idle.Milliseconds(), lock.Milliseconds())
	feed := plain + ";\n	" + lockFeed
	return begins{plain: plain, feed: feed}
}

// horizonQuery finds the transaction id up to which the feed can be read. A
// writer is a transaction that has the feed's lock. This statement
//
//	(a) takes xmax from its snapshot, which Postgres makes before it runs it,
//	(b) then reads the table of locks once: the writers, and their ids,
//
// and the horizon is xmax or the lowest id of a writer. The page is read after
// that, in (c) a statement of its own with a newer snapshot. Then a writer whose
// id is below the horizon has ended, and (c) sees its events:
//
//   - Its id is below xmax, so it had the id at (a), and the lock before that.
//     One that still waited for the lock at (b) gets a higher id.
//   - If it had ended at (b), then (c) sees what it stored: a transaction becomes
//     visible first and lets go of its locks second.
//   - Otherwise (b) found its lock, and so its id, and the horizon isn't above it.
//
// There is one gap in the last point. A transaction has its id a moment before
// the lock on that id, which is where (b) finds it. So a writer without an id
// may have one. Then it is one of those that were running at (a) and have no
// such lock, and the horizon isn't above the lowest of these that still runs. A
// writer that has no id at all will get xmax or a higher one.
//
// An event's position can be above its writer's id and never below it, so the
// same holds for positions. pg_locks shows all locks to every role, unlike
// pg_stat_activity, and has the low 32 bits of the ids. Those of transactions
// that run are less than 2^31 away from xmax.
//
// The generation makes sure that (a), (b) and (c) ran in one history: a page
// of another generation is read again.
var horizonQuery = fmt.Sprintf(`WITH a AS MATERIALIZED (
		SELECT pg_current_snapshot() AS snapshot, pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS xmax
	), b AS MATERIALIZED (
		SELECT locktype, virtualtransaction AS tx, transactionid::text::bigint AS id FROM pg_locks
		WHERE granted AND (locktype = 'transactionid' AND mode = 'ExclusiveLock'
			OR locktype = 'advisory' AND classid = %d AND objid = 'events'::regclass AND objsubid = 2
				AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))
	), writers AS MATERIALIZED (
		SELECT i.id FROM b w LEFT JOIN b i ON i.tx = w.tx AND i.locktype = 'transactionid' WHERE w.locktype = 'advisory'
	)
	SELECT f.generation, pg_is_in_recovery(), least(a.xmax,
		(SELECT min(a.xmax + ((id - a.xmax + 2147483648) & 4294967295) - 2147483648) FROM writers),
		CASE WHEN EXISTS (SELECT FROM writers WHERE id IS NULL) THEN (
			SELECT min(x::text::bigint) FROM pg_snapshot_xip(a.snapshot) x
			WHERE NOT EXISTS (SELECT FROM b WHERE b.locktype = 'transactionid' AND b.id = x::text::bigint & 4294967295)
				AND pg_xact_status(x) = 'in progress')
		END)
	FROM a, feed f`, schema.FeedLock)

// recorded and current are the history that the generation belongs to, in a row f
// of feed, and the one that the database has now, in h from botcore_history. The
// cluster is not among them: see page.
const (
	recorded = `(f.timeline, f.stats_since, f.events_table, f.database)`
	current  = `(h.timeline, h.stats_since, h.events_table, h.database)`
)

// feedPage is a statement that reads a page. from gives the rows, as a query
// of eventCols that ends with ORDER BY and LIMIT and may use h.horizon. The
// first three parameters are the position to read after, and the fourth is what
// horizonQuery found. The
// limit is written into the statement at :limit, because the planner reads the
// whole log if it doesn't know how small it is.
func feedPage(from string) string {
	return `WITH h AS MATERIALIZED (
			SELECT f.generation, $4::bigint + f.pos_offset AS horizon,
				pg_snapshot_xmax(pg_current_snapshot())::text::bigint + f.pos_offset AS newest, f.deletes,
				f.moved OR f.cluster IS DISTINCT FROM h.cluster AS moved, pg_is_in_recovery() AS replays,
				` + recorded + ` IS DISTINCT FROM ` + current + ` AS other, h.timeline IS NULL AS unsure
			FROM feed f, botcore_history('events') h
		)
		SELECT h.generation, h.horizon, h.newest, h.moved, h.replays, h.other, h.unsure, h.deletes, coalesce((SELECT max(pos) FROM events), 0) AS last,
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

	// The limit is on the tenant's events, so a page costs the same however few
	// of them are in the scope.
	// $6 and $7 are a model.Scope's PathRange, compared byte by byte.
	scopePage = feedPage(`SELECT ` + eventCols(`t.scope ~>=~ $6::text AND t.scope ~<~ $7::text`) + ` FROM (
			SELECT * FROM events e WHERE e.tenant = $5::text AND ` + afterPosition + ` ` + feedOrder + `
		) e JOIN threads t ON t.id = e.thread_id`)

	// Each thread is read on its own from the place on, in events_thread_feed.
	// That has all that the order needs, so only the events of the page itself
	// are read from the table.
	threadsPage = feedPage(`SELECT ` + eventCols(`true`) + ` FROM (
			SELECT e.pos, e.thread_id, e.seq, t.scope, t.root_id FROM threads t CROSS JOIN LATERAL (
				SELECT e.pos, e.thread_id, e.seq FROM events e WHERE e.thread_id = t.id AND ` + afterPosition + `
				ORDER BY e.pos, e.seq LIMIT :limit
			) e
			WHERE (t.id = ANY ($5::text[]::uuid[]) OR t.root_id = ANY ($6::text[]::uuid[])) AND t.log_pos >= $1::bigint
			` + feedOrder + `
		) t JOIN events e ON e.thread_id = t.thread_id AND e.seq = t.seq`)

	// The threads in a scope with events after a place, and how many threads were
	// looked at. $1 and $2 are a PathRange.
	scopeThreads = fmt.Sprintf(`SELECT count(*), coalesce(array_agg(id::text) FILTER (WHERE log_pos >= $3), '{}')
		FROM (SELECT id, log_pos FROM threads WHERE scope ~>=~ $1::text AND scope ~<~ $2::text LIMIT %d) t`, scopeLooks+1)
)

// A scope below a tenant is read by its threads, if no more than scopeLooks are
// in it and no more than scopeReads have something new. Otherwise it is read
// from all events of the tenant: a page takes up to its limit from each thread.
const (
	scopeLooks = 5000
	scopeReads = 256
)

// inScope returns the threads to read for a scope, or false if there are too
// many. It must run after the horizon was found. Then it sees every thread that
// has an event below it, because the event's transaction or an earlier one made
// the thread.
func inScope(ctx context.Context, pool *pgxpool.Pool, scope model.Scope, after model.Position) ([]string, bool, error) {
	if len(scope) < 2 {
		return nil, false, nil
	}
	from, to := scope.PathRange()
	var n int
	var threads []string
	if err := pool.QueryRow(ctx, scopeThreads, from, to, after.N).Scan(&n, &threads); err != nil {
		return nil, false, dbErr(ctx, err)
	}
	return threads, n <= scopeLooks && len(threads) <= scopeReads, nil
}

// noThread is the thread of a position between two transactions. It comes
// before every other id.
const noThread = "00000000-0000-0000-0000-000000000000"

// errAgain says that the generation was raised while a page was being read.
var errAgain = errors.New("the generation was raised meanwhile")

// horizon is how far the feed can be read, in the generation it was found in.
type horizon struct{ generation, id int64 }

// errOther says that the generation belongs to another history of the database
// than the one it has now.
var errOther = errors.New("the database has another history than its generation")

// read finds the horizon and calls fn to read pages up to it.
func (s *Store) read(ctx context.Context, fn func(*pgxpool.Pool, horizon) (store.Page, error)) (store.Page, error) {
	pool, err := s.feeds()
	if err != nil {
		return store.Page{}, err
	}
	var raised string
	for try := 1; ; try++ {
		var h horizon
		var replays bool
		if err := pool.QueryRow(ctx, horizonQuery).Scan(&h.generation, &replays, &h.id); err != nil {
			return store.Page{}, dbErr(ctx, err)
		}
		if replays {
			return store.Page{}, fmt.Errorf("%w: %w", model.ErrUnavailable, standby())
		}
		p, err := fn(pool, h)
		switch {
		case try == 5 && (errors.Is(err, errOther) || errors.Is(err, errAgain)):
			return store.Page{}, fmt.Errorf("%w: %w, again and again", model.ErrUnavailable, err)
		case errors.Is(err, errOther):
			c, err := histories(ctx, pool)
			if err != nil {
				return store.Page{}, err
			}
			did, err := s.NoteHistory(ctx, c)
			if err != nil {
				return store.Page{}, err
			}
			if did {
				raised = fmt.Sprintf("from (%s) to (%s)", c.Was, c.Is)
			}
		case errors.Is(err, errAgain):
		default:
			p.Raised = raised
			return p, err
		}
	}
}

// histories reads the history that the generation belongs to, and the one that the
// database has now.
func histories(ctx context.Context, q querier) (*store.HistoryChanged, error) {
	var c store.HistoryChanged
	into := func(h *store.History) []any {
		return []any{(*zeronull.Text)(&h.Cluster), (*zeronull.Int8)(&h.Timeline), (*zeronull.Timestamptz)(&h.Since), &h.Table, &h.Database}
	}
	err := q.QueryRow(ctx, `SELECT f.generation, f.moved, f.cluster, f.timeline, f.stats_since, f.events_table, f.database,
			h.cluster, h.timeline, h.stats_since, h.events_table, h.database
		FROM feed f, botcore_history('events') h`).
		Scan(slices.Concat([]any{&c.Generation, &c.Noted}, into(&c.Was), into(&c.Is))...)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	c.Moved = c.Noted || c.Was.Cluster != c.Is.Cluster
	return &c, nil
}

// History implements store.Feeds.
func (s *Store) History(ctx context.Context) (now store.History, tracked bool, err error) {
	c, err := histories(ctx, s.pool)
	if err != nil {
		return now, false, err
	}
	return c.Is, c.Is.Timeline != 0, nil
}

// NoteHistory implements store.Feeds.
func (s *Store) NoteHistory(ctx context.Context, c *store.HistoryChanged) (raised bool, err error) {
	if c.Moved {
		_, err := s.pool.Exec(ctx, noteMoved, c.Generation)
		return false, dbErr(ctx, err)
	}
	generation, err := s.raise(ctx, true)
	return generation != 0, err
}

// noteMoved writes down that the log of the generation $1 is from another cluster.
const noteMoved = `UPDATE feed SET moved = true WHERE generation = $1`

func page(ctx context.Context, pool *pgxpool.Pool, h horizon, query string, after model.Position, limit int, args ...any) (store.Page, error) {
	thread := after.Thread
	if thread == "" {
		thread = noThread
	}
	query = strings.ReplaceAll(query, ":limit", strconv.Itoa(max(limit, 0)))
	rows, err := pool.Query(ctx, query, append([]any{after.N, thread, after.Seq, h.id}, args...)...)
	if err != nil {
		return store.Page{}, dbErr(ctx, err)
	}
	var p store.Page
	var newest, last int64
	var e store.Fed
	var data []byte
	var scope string
	var moved, replays, other, covered bool
	read := 0
	if _, err := pgx.ForEachRow(rows, []any{&p.Generation, &p.End.N, &newest, &moved, &replays, &other, &p.Unsure, &p.Deletes, &last, &e.At.N, &e.At.Thread, &e.At.Seq, &e.TurnID,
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
	switch {
	case replays: // another server than the one that gave the horizon
		return store.Page{}, fmt.Errorf("%w: %w", model.ErrUnavailable, standby())
	case p.Generation != h.generation:
		return store.Page{}, errAgain
	case moved:
	case other:
		return store.Page{}, errOther
	case last >= newest:
		// The cluster has no name that could be read, or says the old one. New
		// transactions will come past these events, so it has to be written down.
		moved = true
		if _, err := pool.Exec(ctx, noteMoved, p.Generation); err != nil {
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
	return s.read(ctx, func(pool *pgxpool.Pool, h horizon) (store.Page, error) {
		return page(ctx, pool, h, tailPage, after, limit)
	})
}

// Feed implements store.Feeds. The parts of a selector are read in a
// statement each, because each has an index of its own.
func (s *Store) Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (store.Page, error) {
	threads, trees, scopes := store.SplitSelector(sel)
	isNot := func(id string) bool { return !isID(id) }
	threads, trees = slices.DeleteFunc(threads, isNot), slices.DeleteFunc(trees, isNot)
	return s.read(ctx, func(pool *pgxpool.Pool, h horizon) (store.Page, error) {
		var pages []store.Page
		if len(threads)+len(trees) > 0 || len(scopes) == 0 {
			p, err := page(ctx, pool, h, threadsPage, after, limit, threads, trees)
			if err != nil {
				return store.Page{}, err
			}
			pages = append(pages, p)
		}
		for _, scope := range scopes {
			some, few, err := inScope(ctx, pool, scope, after)
			if err != nil {
				return store.Page{}, err
			}
			var p store.Page
			if few {
				p, err = page(ctx, pool, h, threadsPage, after, limit, some, []string{})
			} else {
				from, to := scope.PathRange()
				p, err = page(ctx, pool, h, scopePage, after, limit, scope.Tenant(), from, to)
			}
			if err != nil {
				return store.Page{}, err
			}
			pages = append(pages, p)
		}
		return store.MergePages(pages), nil
	})
}

// nextGeneration is higher than the one before, and has the seconds since 1970
// above 31 random bits. An older backup of the database can be restored and
// raised within the second, or by a server whose clock is behind, and still gets
// a number that no reader has seen.
const nextGeneration = `greatest(generation, extract(epoch FROM clock_timestamp())::bigint << 31) + 1 + floor(random() * 2147483647)::bigint`

// RaiseGeneration implements store.Feeds.
func (s *Store) RaiseGeneration(ctx context.Context) (int64, error) { return s.raise(ctx, false) }

// raise raises the generation and returns the new one. If only another history
// is a reason to, it returns 0 when there is none: of several that notice it at
// once, the first raises it.
func (s *Store) raise(ctx context.Context, ifOther bool) (generation int64, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		if ifOther {
			// Storing waits behind this one. Another try comes soon.
			if _, err := t.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
				return err
			}
		}
		// Wait for the transactions that store events, and keep others from
		// it: a position made with the old offset must not appear later.
		if _, err := t.Exec(ctx, `LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		err := t.QueryRow(ctx, `UPDATE feed f SET
				cluster = h.cluster, timeline = h.timeline, stats_since = h.stats_since, events_table = h.events_table,
				database = h.database, moved = false,
				generation = `+nextGeneration+`,
				pos_offset = greatest(pos_offset, coalesce((SELECT max(pos) FROM events), 0) + 1 - pg_current_xact_id()::text::bigint)
			FROM botcore_history('events') h
			WHERE NOT $1 OR `+recorded+` IS DISTINCT FROM `+current+`
			RETURNING generation`, ifOther).Scan(&generation)
		if ifOther && errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if !ifOther && isLockTimeout(err) {
		err = &model.FixError{Err: fmt.Errorf("another transaction has botcore's events locked, so nothing was changed: %w", err),
			Fix: "run it again, and if that doesn't help, look for what holds the lock on the table events, such as an index build"}
	}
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

// TextSteps implements store.Store.
func (s *Store) TextSteps(ctx context.Context, keys []store.TextKey) ([]store.TextState, error) {
	out := make([]store.TextState, len(keys))
	var at, epochs []int64
	var threads, owners []string
	var turns, steps []*string
	for i, k := range keys {
		// The keys come from different runners, so one that the database refuses
		// must not fail the others. Such a key names nothing.
		if !isID(k.Lease.Thread) || model.CheckText(k.Lease.Owner) != nil {
			continue
		}
		var turn, step *string
		if isID(k.Turn) && model.CheckText(k.Step) == nil {
			turn, step = &k.Turn, &k.Step
		}
		at, epochs = append(at, int64(i)), append(epochs, k.Lease.Epoch)
		threads, owners = append(threads, k.Lease.Thread), append(owners, k.Lease.Owner)
		turns, steps = append(turns, turn), append(steps, step)
	}
	rows, err := s.pool.Query(ctx, `SELECT k.at, t.scope, t.root_id::text, coalesce((
			SELECT s.attempts FROM steps s JOIN turns u ON u.id = s.turn_id
			WHERE u.id = k.turn::uuid AND u.thread_id = t.id AND u.status = 'running'
			  AND s.key = k.step AND s.state = 'begun' AND s.epoch = t.epoch), 0)
		FROM unnest($1::bigint[], $2::text[], $3::bigint[], $4::text[], $5::text[], $6::text[]) AS k (at, thread, epoch, owner, turn, step)
		JOIN threads t ON t.id = k.thread::uuid AND t.epoch = k.epoch AND t.owner = k.owner`,
		at, threads, epochs, owners, turns, steps)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	var i int64
	var scope, root string
	var attempt int
	_, err = pgx.ForEachRow(rows, []any{&i, &scope, &root, &attempt}, func() error {
		out[i] = store.TextState{Held: true, Attempt: attempt, Scope: model.ParseScope(scope), Root: root}
		return nil
	})
	return out, dbErr(ctx, err)
}
