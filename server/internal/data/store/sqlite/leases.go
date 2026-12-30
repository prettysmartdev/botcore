package sqlite

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// offered is true for a row of threads or deletions that one of the runtimes in
// the JSON array $1 can have, at some version. The sets don't depend on the row,
// so SQLite builds each once. A runner token can name thousands of pairs, and
// going through those for each row would take seconds.
const offered = `((runtime, '') IN (SELECT value ->> 'Name', value ->> 'Tenant' FROM json_each($1))
	OR (runtime, tenant) IN (SELECT value ->> 'Name', value ->> 'Tenant' FROM json_each($1)))`

// served is true for a row of threads that one of the runtimes in the JSON array
// $3 can go on with. It uses sets for the same reason.
const served = `((runtime, '') IN ` + names3 + ` OR (runtime, tenant) IN ` + names3 + `) AND EXISTS (
	SELECT 1 FROM (SELECT ` + headVersion + ` AS version) head WHERE head.version = ''
		OR (runtime, '', '') IN ` + versions3 + ` OR (runtime, tenant, '') IN ` + versions3 + `
		OR (runtime, '', head.version) IN ` + versions3 + ` OR (runtime, tenant, head.version) IN ` + versions3 + `)`

const (
	names3    = `(SELECT value ->> 'Name', value ->> 'Tenant' FROM json_each($3))`
	versions3 = `(SELECT value ->> 'Name', value ->> 'Tenant', value ->> 'Version' FROM json_each($3))`
)

// Ready implements store.Store. It only reads: a thread that somebody is
// claiming may be listed, and then the claim finds nothing. It reads one state,
// in which the groups exclude each other, so no thread is listed twice, unless
// its lease runs out in the middle, and looking at it twice does no harm.
func (s *Store) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	limit = max(limit, 0)
	// When ctx ends, package sql rolls back in the background, and Rollback here
	// doesn't wait for that. Closing the connection does. Without it, the file
	// could close while this still reads.
	r, err := s.read.Conn(ctx)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	defer func() { _ = r.Close() }() // gives it to the next reader
	tx, err := r.BeginTx(ctx, nil)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	defer func() { _ = tx.Rollback() }() // it only reads
	c := &conn{q: tx, clock: &s.clock}
	var out []driver.Wake
	var w driver.Wake
	if err := c.Each(ctx, []any{&w.Thread, &w.Tenant}, func() { out = append(out, w) }, `
		WITH settling AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE `+claimable+` AND (settle OR owner IS NOT NULL) AND settle
			ORDER BY ready_at LIMIT $1
		), lost AS MATERIALIZED (
			SELECT id, tenant, ready_at, `+served+` AS served FROM threads
			WHERE `+claimable+` AND (settle OR owner IS NOT NULL) AND owner IS NOT NULL AND NOT settle
		), served AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM lost WHERE served ORDER BY ready_at LIMIT $1
		), unserved AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM lost WHERE NOT served ORDER BY random() LIMIT min($1, $4)
		), held AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE owner IN (SELECT value FROM json_each($2)) AND (idle OR settle AND EXISTS (SELECT 1 FROM turns
				WHERE thread_id = threads.id AND status = 'queued' AND cancel_requested)) AND ready_at <= :now
			  AND lease_until >= :lease
			ORDER BY ready_at LIMIT $1
		)
		SELECT id, tenant FROM (
			SELECT 0 AS grp, ready_at, id, tenant FROM settling
			UNION ALL
			SELECT 0, ready_at, id, tenant FROM served
			UNION ALL
			SELECT 0, ready_at, id, tenant FROM unserved
			UNION ALL
			SELECT 1, ready_at, id, tenant FROM held
		)
		ORDER BY grp, ready_at, id`, limit, list(runners), list(runtimes), store.ReadyUnserved); err != nil {
		return nil, dbErr(ctx, err)
	}
	runnable, err := s.runnable(ctx, c, runtimes, limit, perTenant)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return append(out, runnable...), nil
}

// unowned is true for a thread that is in the index threads_runnable.
const unowned = `ready_at IS NOT NULL AND owner IS NULL AND NOT settle`

// lookFor is how long a look goes from tenant to tenant. It ends early only if very
// many of them have nothing that can run here.
const lookFor = time.Second

// TimeLooks has looks for ready threads tell from now how long they take. It is for
// tests that say what a look lists, however slow the machine is, and comes before the
// first look.
func (s *Store) TimeLooks(now func() time.Time) { s.timer = now }

// runnable lists threads that can run here. The tenants stand in a ring in the
// order of their names, and each look goes on where the last ones for the same
// offers ended. So it reads no more tenants than it needs, and every tenant gets
// its turn. A look that fails lists nothing and moves no place.
func (s *Store) runnable(ctx context.Context, c *conn, runtimes []store.RuntimeVersion, limit, perTenant int) ([]driver.Wake, error) {
	perTenant = min(perTenant, limit) // so that the first tenant has room
	if perTenant <= 0 {
		return nil, nil
	}
	r, err := newRing(ctx, c, runtimes)
	if err != nil {
		return nil, err
	}
	var groups [][]driver.Wake // one for each tenant
	n := 0
	start, unplaced := s.places.start(runtimes)
	way := walk{from: start}
	now, late := s.timer, false
	if now == nil {
		now = time.Now
	}
	began := now()
	for tenant, round, wrapped := start, start == "", false; n < limit; {
		next, ok, err := r.next(ctx, tenant)
		if err != nil {
			return nil, err
		}
		if !ok && !round {
			tenant, round, wrapped = "", true, true // from the first on
			continue
		}
		if !ok || round && start != "" && next > start {
			way.whole = true
			break
		}
		wakes, err := r.threads(ctx, next, perTenant)
		if err != nil {
			return nil, err
		}
		room := limit - n
		if len(wakes) > 0 {
			groups, n = append(groups, wakes[:min(len(wakes), room)]), n+min(len(wakes), room)
		}
		if len(wakes) > room {
			break // this wasn't its turn yet: the next look begins with it
		}
		way.to, way.wrapped = next, wrapped
		tenant = next
		if late = n < limit && now().Sub(began) >= lookFor; late {
			break
		}
	}
	if n > 0 || !way.whole {
		if !way.whole {
			// The runtimes whose threads all lie elsewhere need a place too, or no look
			// might ever come there.
			if err := r.find(ctx, unplaced); err != nil {
				return nil, err
			}
		}
		s.places.moved(runtimes, r.busy, way)
	}
	again := s.places.goesOn(way, late)
	// So that two processes that look together don't begin with the same.
	rand.Shuffle(len(groups), func(i, j int) { groups[i], groups[j] = groups[j], groups[i] })
	out := slices.Concat(groups...)
	if again {
		out = append(out, driver.Wake{})
	}
	return out, nil
}

// ring finds the tenants with unowned threads of the runtimes that are offered.
type ring struct {
	c *conn
	// The versions that are offered, by runtime and tenant. The tenant is empty
	// for an offer to all.
	offers map[string]map[string][]string
	all    []string // the runtimes that are offered to all tenants
	own    []string // the tenants with threads for an offer to them alone, sorted
	found  map[pair]bool
}

// pair is a runtime with threads, and the tenant if it was looked for only there.
type pair struct{ Runtime, Tenant string }

// busy reports whether the look found threads of the offer's runtime.
func (r *ring) busy(o store.RuntimeVersion) bool { return r.found[pair{o.Name, o.Tenant}] }

// ownQuery finds those of the pairs in the JSON array $1 that have threads.
const ownQuery = `SELECT w.value ->> 'Runtime', w.value ->> 'Tenant' FROM json_each($1) w
	WHERE EXISTS (SELECT 1 FROM threads
		WHERE runtime = w.value ->> 'Runtime' AND tenant = w.value ->> 'Tenant' AND ` + unowned + `)`

func newRing(ctx context.Context, c *conn, runtimes []store.RuntimeVersion) (*ring, error) {
	r := &ring{c: c, offers: map[string]map[string][]string{}, found: map[pair]bool{}}
	alone := []pair{}
	for _, o := range runtimes {
		if r.offers[o.Name] == nil {
			r.offers[o.Name] = map[string][]string{}
		}
		if r.offers[o.Name][o.Tenant] == nil { // or it is another version
			if o.Tenant != "" {
				alone = append(alone, pair{o.Name, o.Tenant})
			} else {
				r.all = append(r.all, o.Name)
			}
		}
		r.offers[o.Name][o.Tenant] = append(r.offers[o.Name][o.Tenant], o.Version)
	}
	if len(alone) == 0 {
		return r, nil
	}
	var p pair
	err := c.Each(ctx, []any{&p.Runtime, &p.Tenant}, func() { r.found[p] = true; r.own = append(r.own, p.Tenant) }, ownQuery, alone)
	slices.Sort(r.own)
	r.own = slices.Compact(r.own)
	return r, err
}

// find looks whether any tenant has threads of these runtimes, if that isn't known.
func (r *ring) find(ctx context.Context, runtimes map[string]bool) error {
	for name := range runtimes {
		if r.found[pair{Runtime: name}] {
			continue
		}
		if _, _, err := r.nextOf(ctx, name, ""); err != nil {
			return err
		}
	}
	return nil
}

// next returns the first tenant after the given one. It takes one step in the
// index for each runtime, however many threads the tenants have.
func (r *ring) next(ctx context.Context, after string) (tenant string, ok bool, err error) {
	if i, _ := slices.BinarySearch(r.own, after+"\x00"); i < len(r.own) {
		tenant, ok = r.own[i], true
	}
	for _, name := range r.all {
		t, found, err := r.nextOf(ctx, name, after)
		if err != nil {
			return "", false, err
		}
		if found && (!ok || t < tenant) {
			tenant, ok = t, true
		}
	}
	return tenant, ok, nil
}

// nextOf is next for one of the runtimes that are offered to all.
func (r *ring) nextOf(ctx context.Context, runtime, after string) (tenant string, ok bool, err error) {
	err = r.c.Get(ctx, []any{&tenant}, `SELECT tenant FROM threads
		WHERE runtime = $1 AND `+unowned+` AND tenant > $2 ORDER BY tenant LIMIT 1`, runtime, after)
	if errors.Is(err, ops.ErrNoRow) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	r.found[pair{Runtime: runtime}] = true
	return tenant, true, nil
}

// threads lists the tenant's threads that can run here, the one that has been
// ready longest first. A thread that waits for a version of its runtime that
// nobody here has isn't one of them.
func (r *ring) threads(ctx context.Context, tenant string, limit int) ([]driver.Wake, error) {
	type thread struct {
		id string
		at int64
	}
	var found []thread
	var t thread
	for name, offers := range r.offers {
		versions := slices.Concat(offers[""], offers[tenant])
		if len(versions) == 0 {
			continue
		}
		if err := r.c.Each(ctx, []any{&t.id, &t.at}, func() { found = append(found, t) }, `
			SELECT id, ready_at FROM threads
			WHERE runtime = $1 AND tenant = $2 AND `+unowned+` AND ready_at <= :now
			  AND ($3 OR (SELECT head.version = '' OR head.version IN (SELECT value FROM json_each($4))
				FROM (SELECT `+headVersion+` AS version) head))
			ORDER BY ready_at LIMIT $5`, name, tenant, slices.Contains(versions, ""), versions, limit); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(found, func(a, b thread) int { return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.id, b.id)) })
	var out []driver.Wake
	for _, t := range found[:min(len(found), limit)] {
		out = append(out, driver.Wake{Thread: t.id, Tenant: tenant})
	}
	return out, nil
}

// Claim implements store.Store. No other writer runs meanwhile, so a plain
// update is enough.
func (s *Store) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	if err := model.CheckOwner(owner); err != nil {
		return nil, err
	}
	s.clock.leases(ttl)
	l := &model.Lease{Thread: thread, Owner: owner}
	err := s.inTx(ctx, func(t *txn) error {
		err := t.Get(ctx, []any{&l.Epoch}, `UPDATE threads SET owner = $2, epoch = epoch + 1, settle = 0, idle = 0,
				lease_until = :now + $3
			WHERE id = $1 AND `+claimable+` RETURNING epoch`, ops.Ident(thread), ops.Key(owner), ttl.Microseconds())
		if errors.Is(err, ops.ErrNoRow) {
			l = nil
			return nil
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return l, nil
}

// extendable is true for a row of threads whose lease Renew extends by $4: no
// turn waits for the owner to accept it, or not for that long yet.
const extendable = `(CASE WHEN idle THEN coalesce(ready_at > :now - $4, 1)
	ELSE EXISTS (SELECT 1 FROM turns WHERE thread_id = threads.id AND status = 'running' AND epoch = threads.epoch) END)`

// Renew implements store.Store. A lease that ran out is still renewed if
// nobody else has claimed the thread.
func (s *Store) Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]model.LeaseState, error) {
	states := make([]model.LeaseState, len(leases))
	if len(leases) == 0 {
		return states, nil
	}
	s.clock.leases(ttl)
	err := s.inTx(ctx, func(t *txn) error {
		// The writer transaction sees one state for an exact lease identity.
		// A repeated entry still gets its answer in place, without repeating
		// the same UPDATE. Keep epochs and owners distinct, and start fresh
		// if inTx has to run the transaction again.
		seen := map[model.Lease]int{}
		for i, l := range leases {
			if previous, ok := seen[l]; ok {
				states[i] = states[previous]
				continue
			}
			seen[l] = i
			st := model.LeaseState{Thread: l.Thread}
			var extended bool
			err := t.Get(ctx, []any{&st.Waiting, &extended}, `UPDATE threads SET lease_until = CASE WHEN `+extendable+` THEN :now + $4 ELSE lease_until END
				WHERE id = $1 AND epoch = $2 AND owner = $3
				RETURNING idle AND coalesce(ready_at <= :now, 0), `+extendable, ops.Ident(l.Thread), l.Epoch, l.Owner, ttl.Microseconds())
			if errors.Is(err, ops.ErrNoRow) {
				states[i] = model.LeaseState{Thread: l.Thread, Lost: true}
				continue
			}
			if err != nil {
				return err
			}
			st.NotRenewed = !extended
			var turn string
			var epoch int64
			var cancelled bool
			err = t.Get(ctx, []any{&turn, &epoch, &cancelled}, `SELECT id, epoch, cancel_requested FROM turns
				WHERE thread_id = $1 AND status = 'running'`, l.Thread)
			if err != nil && !errors.Is(err, ops.ErrNoRow) {
				return err
			}
			if cancelled {
				st.CancelledTurn = turn
			}
			if epoch == l.Epoch {
				st.RunningTurn = turn
			}
			states[i] = st
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return states, nil
}

// heldNow is true for a thread that takes one of its owner's slots.
const heldNow = `(lease_until > :lease OR EXISTS (SELECT 1 FROM turns
	WHERE thread_id = threads.id AND status = 'running' AND epoch = threads.epoch))`

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.reader().Get(ctx, []any{&n}, `SELECT count(*) FROM threads WHERE owner = $1 AND `+heldNow, owner)
	return n, dbErr(ctx, err)
}

// HeldBy implements store.Store.
func (s *Store) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	out := map[string]int{}
	var owner string
	var n int
	c := s.reader()
	err := c.Each(ctx, []any{&owner, &n}, func() { out[owner] = n }, `SELECT owner, count(*) FROM threads
		WHERE owner IN (SELECT value FROM json_each($1)) AND `+heldNow+` GROUP BY owner`, owners)
	return out, dbErr(ctx, err)
}

// CancelledOf implements store.Store.
func (s *Store) CancelledOf(ctx context.Context, owners []string) ([]store.RunningTurn, error) {
	var out []store.RunningTurn
	var r store.RunningTurn
	err := s.reader().Each(ctx, []any{&r.Thread, &r.Turn, &r.Owner, &r.Trace}, func() { out = append(out, r) },
		`SELECT t.id, u.id, t.owner, coalesce(u.trace_context, '') FROM threads t JOIN turns u ON u.thread_id = t.id
		WHERE t.owner IN (SELECT value FROM json_each($1)) AND u.status = 'running' AND u.epoch = t.epoch AND u.cancel_requested`, owners)
	return out, dbErr(ctx, err)
}
