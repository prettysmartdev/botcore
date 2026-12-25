package sqlite

import (
	"context"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// The feed is in the order of row_id. Only one transaction writes at a time,
// so what a read sees is everything up to the highest number that was ever
// used, and later ones are higher.

// feedEnd is the generation, the number of deletes and the highest number.
const feedEnd = `SELECT generation, deletes, coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'events'), 0) AS last FROM feed`

// feedPage is a statement that reads a page. from is a query of the row_ids to
// look at, as r, in order and up to the limit, and covered says which of them
// are asked for.
func feedPage(from, covered string) string {
	return `SELECT h.generation, h.deletes, h.last, coalesce(e.row_id, 0), coalesce(e.thread_id, ''), coalesce(e.seq, 0), coalesce(e.turn_id, ''),
			coalesce(e.step_key, ''), coalesce(e.type, ''), coalesce(e.id, ''), CASE WHEN ` + covered + ` THEN e.data END,
			coalesce(e.created_at, 0), coalesce(t.scope, ''), coalesce(t.root_id, ''), coalesce(` + covered + `, 0)
		FROM (` + feedEnd + `) h LEFT JOIN (` + from + `) r
			LEFT JOIN events e ON e.row_id = r.r LEFT JOIN threads t ON t.id = e.thread_id
		ORDER BY r.r`
}

var (
	tailPage = feedPage(`SELECT row_id AS r FROM events WHERE row_id > $1 ORDER BY row_id LIMIT $2`, `1`)

	// $4 and $5 are a model.Scope's PathRange.
	scopePage = feedPage(`SELECT row_id AS r FROM events WHERE tenant = $3 AND row_id > $1 ORDER BY row_id LIMIT $2`,
		`t.scope >= $4 AND t.scope < $5`)

	// CROSS JOIN makes SQLite go from the threads to their events.
	threadsPage = feedPage(`SELECT e.row_id AS r FROM threads t CROSS JOIN events e ON e.thread_id = t.id
		WHERE t.id IN (SELECT value FROM json_each($3) UNION SELECT id FROM threads WHERE root_id IN (SELECT value FROM json_each($4)))
			AND e.row_id > $1 ORDER BY e.row_id LIMIT $2`, `1`)

	// The same for the threads in a scope. $3 and $4 are a PathRange.
	narrowPage = feedPage(`SELECT e.row_id AS r FROM threads t CROSS JOIN events e ON e.thread_id = t.id
		WHERE t.scope >= $3 AND t.scope < $4 AND e.row_id > $1 ORDER BY e.row_id LIMIT $2`, `1`)

	// How many threads are in a scope, and how many events they have after $1,
	// counted no further than needed.
	scopeSize = fmt.Sprintf(`SELECT (SELECT count(*) FROM (SELECT 1 FROM threads WHERE scope >= $2 AND scope < $3 LIMIT %d)),
		(SELECT count(*) FROM (SELECT 1 FROM (SELECT id FROM threads WHERE scope >= $2 AND scope < $3 LIMIT %[1]d) t
			CROSS JOIN events e ON e.thread_id = t.id WHERE e.row_id > $1 LIMIT %d))`, scopeLooks+1, scopeReads+1)
)

// A scope below a tenant is read by its threads, if no more than scopeLooks are
// in it and they have no more than scopeReads events to come. Otherwise it is
// read from all events of the tenant: a page by threads sorts all that is to come.
const (
	scopeLooks = 5000
	scopeReads = 20000
)

// narrow says whether to read a scope by its threads. Both ways give the same
// events.
func (s *Store) narrow(ctx context.Context, scope model.Scope, after model.Position) (bool, error) {
	if len(scope) < 2 {
		return false, nil
	}
	from, to := scope.PathRange()
	var threads, events int
	err := s.reader().get(ctx, []any{&threads, &events}, scopeSize, after.N, from, to)
	return threads <= scopeLooks && events <= scopeReads, dbErr(ctx, err)
}

func (s *Store) page(ctx context.Context, query string, after model.Position, limit int, args ...any) (store.Page, error) {
	var p store.Page
	var e store.Fed
	var scope string
	var created int64
	var covered bool
	read := 0
	err := s.reader().each(ctx, []any{&p.Generation, &p.Deletes, &p.End.N, &e.At.N, &e.ThreadID, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID,
		fromJSON{&e.Data}, &created, &scope, &e.Root, &covered}, func() {
		if e.Seq == 0 {
			return // the page is empty
		}
		read++
		p.To = e.At
		if covered {
			e.Time, e.Scope = time.UnixMicro(created), model.ParseScope(scope)
			p.Events = append(p.Events, e)
		}
	}, query, append([]any{after.N, max(limit, 0)}, args...)...)
	if err != nil {
		return store.Page{}, dbErr(ctx, err)
	}
	p.Stored = p.End
	p.More = limit > 0 && read >= limit
	if !p.More {
		p.To = p.End
	}
	return p, nil
}

// CatchUps implements store.Feeds. Two connections are always left for others.
func (s *Store) CatchUps(n int) int {
	if n <= 0 {
		n = readers / 2
	}
	return min(n, readers-2)
}

// Tail implements store.Feeds.
func (s *Store) Tail(ctx context.Context, after model.Position, limit int) (store.Page, error) {
	raised, err := s.checkFile(ctx)
	if err != nil {
		return store.Page{}, err
	}
	p, err := s.page(ctx, tailPage, after, limit)
	p.Raised = raised
	return p, err
}

// NoteFile writes down which file this is, if that wasn't done before. It is for
// after a migration, so that the first read of a new database has nothing to
// raise.
func (s *Store) NoteFile(ctx context.Context) error {
	is := fileID(s.path)
	if is == "" {
		return nil
	}
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.exec(ctx, `UPDATE feed SET file = $1, generation = `+nextGeneration+` WHERE file IS NULL`, is)
		return err
	})
}

// checkFile raises the generation if it belongs to another file, which this one
// is a copy of. It says what changed if it did. Commits can be missing from a
// copy, and readers have cursors behind them. Of several processes that notice
// it, the first raises it. Once is enough: the file doesn't change while it is
// open.
func (s *Store) checkFile(ctx context.Context) (raised string, err error) {
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.known {
		return "", nil
	}
	is := fileID(s.path)
	if is == "" {
		s.known = true
		return "", nil
	}
	var was string
	if err := s.reader().get(ctx, []any{&was}, `SELECT coalesce(file, '') FROM feed`); err != nil {
		return "", dbErr(ctx, err)
	}
	if was != is {
		did, err := s.raiseFor(ctx, is)
		if err != nil {
			return "", err
		}
		if did {
			raised = fmt.Sprintf("from (%s) to (%s)", store.History{File: was}, store.History{File: is})
		}
	}
	s.known = true
	return raised, nil
}

// raiseFor writes down the file, and raises the generation if it had another one
// or none: without a file, this can be a copy too, from before the first was
// written down. The original may have given out cursors since.
func (s *Store) raiseFor(ctx context.Context, file string) (raised bool, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		n, err := t.exec(ctx, `UPDATE feed SET file = $1, generation = `+nextGeneration+` WHERE file IS NOT $1`, file)
		raised = n > 0
		return err
	})
	return raised && err == nil, err
}

// History implements store.Feeds.
func (s *Store) History(context.Context) (now store.History, tracked bool, err error) {
	file := fileID(s.path)
	return store.History{File: file}, file != "", nil
}

// NoteHistory implements store.Feeds.
func (s *Store) NoteHistory(ctx context.Context, c *store.HistoryChanged) (raised bool, err error) {
	if c.Is.File == "" {
		return false, nil
	}
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if raised, err = s.raiseFor(ctx, c.Is.File); err == nil {
		s.known = true
	}
	return raised, err
}

// Feed implements store.Feeds.
func (s *Store) Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (store.Page, error) {
	raised, err := s.checkFile(ctx)
	if err != nil {
		return store.Page{}, err
	}
	threads, trees, scopes := store.SplitSelector(sel)
	var pages []store.Page
	if len(threads)+len(trees) > 0 || len(scopes) == 0 {
		p, err := s.page(ctx, threadsPage, after, limit, known(threads), known(trees))
		if err != nil {
			return store.Page{}, err
		}
		pages = append(pages, p)
	}
	for _, scope := range scopes {
		few, err := s.narrow(ctx, scope, after)
		if err != nil {
			return store.Page{}, err
		}
		from, to := scope.PathRange()
		var p store.Page
		if few {
			p, err = s.page(ctx, narrowPage, after, limit, from, to)
		} else {
			p, err = s.page(ctx, scopePage, after, limit, scope.Tenant(), from, to)
		}
		if err != nil {
			return store.Page{}, err
		}
		pages = append(pages, p)
	}
	p := store.MergePages(pages)
	p.Raised = raised
	return p, nil
}

// known leaves out what is no id.
func known(ids []string) []string {
	out := []string{}
	for _, id := range ids {
		if model.IsID(id) {
			out = append(out, id)
		}
	}
	return out
}

// nextGeneration is higher than the one before, and has the seconds since 1970
// above 31 random bits. An older copy of the file can be put back and raised
// within the second, or on a host whose clock is behind, and still gets a number
// that no reader has seen.
const nextGeneration = `max(generation, :now / 1000000 << 31) + 1 + (random() & 2147483647)`

// RaiseGeneration implements store.Feeds.
func (s *Store) RaiseGeneration(ctx context.Context) (int64, error) {
	var generation int64
	err := s.inTx(ctx, func(t *txn) error {
		return t.get(ctx, []any{&generation}, `UPDATE feed SET file = coalesce($1, file), generation = `+nextGeneration+` RETURNING generation`, optional{key(fileID(s.path))})
	})
	return generation, err
}

// Threads implements store.Store.
func (s *Store) Threads(ctx context.Context, ids []string) ([]model.Thread, error) {
	out, err := s.reader().eachThread(ctx, `SELECT `+threadCols+` FROM threads WHERE id IN (SELECT value FROM json_each($1))`, known(ids))
	return out, dbErr(ctx, err)
}

// Notifier implements store.Store. SQLite can't tell other processes anything.
func (s *Store) Notifier() store.Notifier { return nil }

// TextSteps implements store.Store.
func (s *Store) TextSteps(ctx context.Context, keys []store.TextKey) ([]store.TextState, error) {
	out := make([]store.TextState, len(keys))
	asked := [][]any{}
	for i, k := range keys {
		// The keys come from different runners, so one that can't be bound must not
		// fail the others. Such a key names nothing.
		if !model.IsID(k.Lease.Thread) || model.CheckText(k.Lease.Owner) != nil {
			continue
		}
		turn, step := k.Turn, k.Step
		if !model.IsID(turn) || model.CheckText(step) != nil {
			turn, step = "", ""
		}
		asked = append(asked, []any{i, k.Lease.Thread, k.Lease.Epoch, k.Lease.Owner, turn, step})
	}
	var i, attempt int
	var scope, root string
	err := s.reader().each(ctx, []any{&i, &scope, &root, &attempt}, func() {
		out[i] = store.TextState{Held: true, Attempt: attempt, Scope: model.ParseScope(scope), Root: root}
	}, `WITH k AS MATERIALIZED (SELECT value ->> 0 AS at, value ->> 1 AS thread, value ->> 2 AS epoch, value ->> 3 AS owner,
			value ->> 4 AS turn, value ->> 5 AS step FROM json_each($1))
		SELECT k.at, t.scope, t.root_id, coalesce((
			SELECT s.attempts FROM steps s JOIN turns u ON u.id = s.turn_id
			WHERE u.id = k.turn AND u.thread_id = t.id AND u.status = 'running'
			  AND s.key = k.step AND s.state = 'begun' AND s.epoch = t.epoch), 0)
		FROM k CROSS JOIN threads t ON t.id = k.thread AND t.epoch = k.epoch AND t.owner = k.owner`, asked)
	return out, dbErr(ctx, err)
}
