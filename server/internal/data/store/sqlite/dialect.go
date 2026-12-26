package sqlite

import (
	"strings"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// dialect has SQLite's words for the operations that both stores share.
var dialect = ops.New(ops.Dialect{
	Now:      `:now`,
	Began:    `:now`,
	In:       `IN (SELECT value FROM json_each(%s))`,
	Rows:     `SELECT value AS id FROM json_each(%s)`,
	IsUnique: isUnique,
	Err:      dbErr,
	StepAge:  `SELECT :now - created_at FROM steps WHERE turn_id = $1 AND key = $2`,
	Extend:   `UPDATE threads SET lease_until = :now + $2 WHERE id = $1`,
	MarkCancelled: []string{
		`INSERT INTO signals (thread_id, turn_id, kind, created_at)
			SELECT thread_id, id, 'cancel', :now` + marked + `
			AND NOT EXISTS (SELECT 1 FROM signals s WHERE s.turn_id = turns.id AND s.kind = 'cancel')`,
		`UPDATE turns SET cancel_requested = 1 WHERE id IN (SELECT id` + marked + `)`,
		`UPDATE signals SET cancelled = 1
			WHERE thread_id IN (SELECT value FROM json_each($1)) AND kind = 'steer' AND used_at IS NULL AND $2 IS NULL`,
		`UPDATE threads SET settle = 1, ` + makeReady + ` WHERE id IN (SELECT thread_id` + marked + `)`,
		`SELECT w.id, w.tenant, coalesce(w.owner, ''), m.id, m.trace, coalesce(w.lease_until > :lease, 0) AND m.status = 'running'
			FROM (SELECT id, thread_id, n, status, coalesce(trace_context, '') AS trace` + marked + `) m JOIN threads w ON w.id = m.thread_id
			ORDER BY w.id, m.n`,
	},
	LeaveDeletions: `INSERT INTO deletions (thread_id, runtime, tenant, scope, refs, created_at, sent_until)
		SELECT t.id, t.runtime, t.tenant, t.scope, (
			SELECT json_group_object(key, json(ref)) FROM (
				SELECT r.key, json_object('value', r.value, 'seq', r.seq) AS ref FROM refs r WHERE r.thread_id = t.id
				UNION ALL SELECT d.key, json_object('value', d.value, 'seq', 0) FROM bots b, json_each(b.refs) d
					WHERE b.name = t.bot_name AND b.version = t.bot_version
						AND NOT EXISTS (SELECT 1 FROM refs r WHERE r.thread_id = t.id AND r.key = d.key))
		), :now, t.lease_until -- null without an owner
		FROM threads t WHERE t.id IN (SELECT value FROM json_each($1)) ORDER BY t.depth DESC, t.id`,
	NameThread: nameThread,
})

// marked are the open turns of the threads $1, or of these just the turn $2.
const marked = ` FROM turns WHERE thread_id IN (SELECT value FROM json_each($1)) AND ` + openTurn + `
	AND ($2 IS NULL OR id = $2)`

// uniques are the columns of the unique indexes that the operations ask for. SQLite
// names these in its error and not the index.
var uniques = map[string]string{
	ops.BotVersions:   "bots.name, bots.version",
	ops.OneActiveTurn: "turns.thread_id",
	ops.SpawnKeys:     "threads.parent_turn_id, threads.spawn_key",
}

// isUnique implements ops.Dialect.IsUnique.
func isUnique(err error, index string) bool {
	return code(err) == sqlite3.SQLITE_CONSTRAINT &&
		strings.Contains(err.Error(), "UNIQUE constraint failed: "+uniques[index]+" (")
}
