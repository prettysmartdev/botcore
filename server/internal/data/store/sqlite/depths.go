package sqlite

import (
	"context"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// The queries of Depths. Those over turns and threads read indexes that only have
// what is unfinished.
var (
	unfinishedQuery = dialect.Text(ops.UnfinishedQuery)

	// $1 is how many tenants keep their names. Those that an owner has lost are in
	// another index than those without one. What :lease is behind the clock when that was
	// set is nothing to a gauge.
	waitingQuery = `WITH waiting AS (
			SELECT tenant, min(ready_at) AS since FROM threads
			WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle AND ready_at <= :now GROUP BY tenant
			UNION ALL
			SELECT tenant, min(max(ready_at, lease_until)) FROM threads
			WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL) AND owner IS NOT NULL
				AND ready_at <= :now AND lease_until < :lease GROUP BY tenant
		), oldest AS MATERIALIZED (
			SELECT tenant, min(since) AS since FROM waiting GROUP BY tenant
		), named AS (
			SELECT tenant FROM oldest ORDER BY since, tenant LIMIT $1
		)
		SELECT coalesce(d.tenant, '') AS name, max(:now - min(o.since), 0)
		FROM oldest o LEFT JOIN named d ON d.tenant = o.tenant GROUP BY name`

	// $1 is as in seenLately, and $2 how many runtimes keep their names. Tokens and
	// runners are few, and have no index for this. The threads of a runner whose lease
	// has run out are ready.
	loadQuery = `WITH known AS (
			SELECT r.value AS name, 0 AS place FROM tokens, json_each(tokens.runtimes) r WHERE kind = 'runner' AND revoked_at IS NULL
			UNION ALL
			SELECT r.value ->> 'name', 1 FROM runners, json_each(runners.runtimes) r WHERE ` + seenLately + `
		), named AS MATERIALIZED (
			SELECT name FROM known GROUP BY name ORDER BY min(place), name LIMIT $2
		), counted AS (
			SELECT runtime, count(*) AS ready, 0 AS running, min(ready_at) AS since FROM threads
			WHERE ready_at IS NOT NULL AND owner IS NULL AND NOT settle AND ready_at <= :now GROUP BY runtime
			UNION ALL
			SELECT runtime, count(*) FILTER (WHERE lease_until < :lease), count(*) FILTER (WHERE lease_until >= :lease),
				min(max(ready_at, lease_until)) FILTER (WHERE lease_until < :lease) FROM threads
			WHERE ready_at IS NOT NULL AND (settle OR owner IS NOT NULL) AND owner IS NOT NULL
				AND ready_at <= :now GROUP BY runtime
		), load AS (
			SELECT name, 0 AS ready, 0 AS running, NULL AS since FROM named
			UNION ALL
			SELECT coalesce(n.name, ''), c.ready, c.running, c.since FROM counted c LEFT JOIN named n ON n.name = c.runtime
		)
		SELECT name, sum(ready), max(coalesce(:now - min(since), 0), 0), sum(running) FROM load GROUP BY name`
)

// Depths implements store.Gauging.
func (s *Store) Depths(ctx context.Context, most int) (out store.Depths, err error) {
	most = max(most, 0)
	c := s.reader()
	var us int64
	age := func() time.Duration { return time.Duration(us) * time.Microsecond }
	var turns store.TenantTurns
	if err := c.Each(ctx, []any{&turns.Tenant, &turns.Status, &turns.Turns}, func() { out.Unfinished = append(out.Unfinished, turns) },
		unfinishedQuery, most); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	var wait store.TenantWait
	if err := c.Each(ctx, []any{&wait.Tenant, &us}, func() {
		wait.Waited = age()
		out.Ready = append(out.Ready, wait)
	}, waitingQuery, most); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	var load store.RuntimeLoad
	if err := c.Each(ctx, []any{&load.Runtime, &load.Ready, &us, &load.Running}, func() {
		load.Oldest = age()
		out.Runtimes = append(out.Runtimes, load)
	}, loadQuery, runnerGone, store.DepthsRuntimes); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	if err := c.Get(ctx, []any{&out.Inbox.Rows, &us}, `SELECT count(*), max(coalesce(:now - min(created_at), 0), 0)
		FROM inbox WHERE decided_at IS NULL`); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	out.Inbox.Oldest = age()
	if err := c.Get(ctx, []any{&out.Outbox.Rows, &us}, fmt.Sprintf(`SELECT count(*), max(coalesce(:now - min(created_at), 0), 0)
		FROM (SELECT created_at FROM outbox ORDER BY id LIMIT %d)`, store.DepthsMost)); err != nil {
		return store.Depths{}, dbErr(ctx, err)
	}
	out.Outbox.Oldest = age()
	err = c.Get(ctx, []any{&out.Generation}, `SELECT generation FROM feed`)
	return out, dbErr(ctx, err)
}
