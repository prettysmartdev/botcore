package ops

// UnfinishedQuery counts the turns that have not ended by tenant and status, for
// store.Gauging. $1 is how many tenants keep their names, and the others are added up
// under an empty one. It reads an index that only has what is unfinished.
var UnfinishedQuery = SQL(`WITH counted AS MATERIALIZED (
		SELECT tenant, status, count(*) AS n FROM turns WHERE ` + OpenTurn + ` GROUP BY tenant, status
	), named AS (
		SELECT tenant FROM counted GROUP BY tenant ORDER BY sum(n) DESC, tenant LIMIT $1
	)
	SELECT coalesce(d.tenant, ''), c.status, CAST(sum(c.n) AS bigint) FROM counted c LEFT JOIN named d ON d.tenant = c.tenant GROUP BY 1, 2`)
