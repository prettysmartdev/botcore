package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// The queries of Depths. Those over turns and threads read indexes that only have
// what is unfinished.
var (
	unfinishedQuery = dialect.Text(ops.UnfinishedQuery)

	// $1 is how many tenants keep their names. Those that an owner has lost are in
	// another index than those without one.
	waitingQuery = `WITH waiting AS (
			SELECT tenant, min(ready_at) AS since FROM threads
			WHERE ` + unowned + ` AND ready_at <= statement_timestamp() GROUP BY tenant
			UNION ALL
			SELECT tenant, min(greatest(ready_at, lease_until)) FROM threads
			WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL) AND owner IS NOT NULL
				AND ready_at <= statement_timestamp() AND lease_until < statement_timestamp() GROUP BY tenant
		), oldest AS MATERIALIZED (
			SELECT tenant, min(since) AS since FROM waiting GROUP BY tenant
		), named AS (
			SELECT tenant FROM oldest ORDER BY since, tenant LIMIT $1
		)
		SELECT coalesce(d.tenant, ''), ` + micros(`statement_timestamp() - min(o.since)`) + `
		FROM oldest o LEFT JOIN named d USING (tenant) GROUP BY 1`

	// $1 is as in seenLately, and $2 how many runtimes keep their names. Tokens and
	// runners are few, and have no index for this. The threads of a runner whose lease
	// has run out are ready.
	loadQuery = `WITH known AS (
			SELECT unnest(runtimes) AS name, 0 AS place FROM tokens WHERE kind = 'runner' AND revoked_at IS NULL
			UNION ALL
			SELECT r ->> 'name', 1 FROM runners, jsonb_array_elements(runtimes) r WHERE ` + seenLately + `
		), named AS MATERIALIZED (
			SELECT name FROM known GROUP BY name ORDER BY min(place), name LIMIT $2
		), counted AS (
			SELECT runtime, count(*) AS ready, 0 AS running, min(ready_at) AS since FROM threads
			WHERE ` + unowned + ` AND ready_at <= statement_timestamp() GROUP BY runtime
			UNION ALL
			SELECT runtime, count(*) FILTER (WHERE lease_until < statement_timestamp()),
				count(*) FILTER (WHERE lease_until >= statement_timestamp()),
				min(greatest(ready_at, lease_until)) FILTER (WHERE lease_until < statement_timestamp()) FROM threads
			WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL) AND owner IS NOT NULL
				AND ready_at <= statement_timestamp() GROUP BY runtime
		), load AS (
			SELECT name, 0 AS ready, 0 AS running, NULL::timestamptz AS since FROM named
			UNION ALL
			SELECT coalesce(n.name, ''), c.ready, c.running, c.since FROM counted c LEFT JOIN named n ON n.name = c.runtime
		)
		SELECT name, sum(ready)::bigint, ` + micros(`statement_timestamp() - min(since)`) + `, sum(running)::bigint FROM load GROUP BY name`

	inboxDepthQuery = `SELECT count(*), ` + micros(`statement_timestamp() - min(created_at)`) + ` FROM inbox WHERE decided_at IS NULL`

	outboxDepthQuery = fmt.Sprintf(`SELECT count(*), `+micros(`statement_timestamp() - min(created_at)`)+`
		FROM (SELECT created_at FROM outbox ORDER BY id LIMIT %d) o`, store.DepthsMost)

	// Of another role, pg_stat_activity may not say when its transaction began.
	feedHeldQuery = fmt.Sprintf(`SELECT CASE WHEN count(*) = 0 OR count(a.xact_start) > 0
			THEN `+micros(`clock_timestamp() - min(a.xact_start)`)+` END
		FROM pg_locks l LEFT JOIN pg_stat_activity a USING (pid)
		WHERE l.locktype = 'advisory' AND l.classid = %d AND l.objid = 'events'::regclass AND l.objsubid = 2
			AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())`, schema.AppendLock)
)

// micros is an interval as whole microseconds, and never less than 0.
func micros(interval string) string {
	return `greatest(coalesce(extract(epoch FROM ` + interval + `) * 1000000, 0), 0)::bigint`
}

// Depths implements store.Gauging.
func (s *Store) Depths(ctx context.Context, most int) (out store.Depths, err error) {
	most = max(most, 0)
	var us, inbox, outbox int64
	var held *int64
	var b pgx.Batch
	b.Queue(unfinishedQuery, most).Query(func(rows pgx.Rows) error {
		var t store.TenantTurns
		_, err := pgx.ForEachRow(rows, []any{&t.Tenant, &t.Status, &t.Turns}, func() error {
			out.Unfinished = append(out.Unfinished, t)
			return nil
		})
		return err
	})
	b.Queue(waitingQuery, most).Query(func(rows pgx.Rows) error {
		var t store.TenantWait
		_, err := pgx.ForEachRow(rows, []any{&t.Tenant, &us}, func() error {
			t.Waited = time.Duration(us) * time.Microsecond
			out.Ready = append(out.Ready, t)
			return nil
		})
		return err
	})
	b.Queue(loadQuery, runnerGone, store.DepthsRuntimes).Query(func(rows pgx.Rows) error {
		var l store.RuntimeLoad
		_, err := pgx.ForEachRow(rows, []any{&l.Runtime, &l.Ready, &us, &l.Running}, func() error {
			l.Oldest = time.Duration(us) * time.Microsecond
			out.Runtimes = append(out.Runtimes, l)
			return nil
		})
		return err
	})
	b.Queue(inboxDepthQuery).QueryRow(func(row pgx.Row) error { return row.Scan(&out.Inbox.Rows, &inbox) })
	b.Queue(outboxDepthQuery).QueryRow(func(row pgx.Row) error { return row.Scan(&out.Outbox.Rows, &outbox) })
	b.Queue(`SELECT generation FROM feed`).QueryRow(func(row pgx.Row) error { return row.Scan(&out.Generation) })
	b.Queue(feedHeldQuery).QueryRow(func(row pgx.Row) error { return row.Scan(&held) })
	if err := s.pool.SendBatch(ctx, &b).Close(); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	out.Inbox.Oldest, out.Outbox.Oldest = time.Duration(inbox)*time.Microsecond, time.Duration(outbox)*time.Microsecond
	if held != nil {
		age := time.Duration(*held) * time.Microsecond
		out.FeedHeld = &age
	}
	return out, nil
}
