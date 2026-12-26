package schema

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// A trigger stores the names of each thread in known_names, and the runtime with its
// tenant in known_runtimes. After every migration to
// Version, whether or not there was something to migrate, two more things are done:
//
//   - The names of all threads that are there are stored if they are missing.
//   - The identifier of each name is checked. All are wrong if the key of the
//     installation is another one, because its row was lost or came from another
//     database.
//
// Both read each name once.

// knowTenants and knowRuntimes store the missing names of so many tenants or runtimes,
// in the order of an index on threads. They go from each name to the next one in it. So
// they take as long as there are names, and not threads. They only read threads.
//
// The first argument is where to begin. They return how many names they came by, and the
// last of them.
const (
	// A tenant is what stands before the first slash of a scope, and '0' is the character
	// after the slash. So this is the first scope of each tenant.
	knowTenants = `WITH RECURSIVE found (scope, n) AS (
			(SELECT scope, 1 FROM threads WHERE scope ~>=~ $1 ORDER BY scope USING ~<~ LIMIT 1)
			UNION ALL
			SELECT (SELECT t.scope FROM threads t WHERE t.scope ~>=~ (split_part(found.scope, '/', 1) || '0') ORDER BY t.scope USING ~<~ LIMIT 1), n + 1
			FROM found WHERE found.scope IS NOT NULL AND n < $2
		), names AS (SELECT split_part(scope, '/', 1) AS name, n FROM found WHERE scope IS NOT NULL), ` + storeFound
	knowRuntimes = `WITH RECURSIVE found (name, n) AS (
			(SELECT runtime, 1 FROM threads WHERE runtime > $1 ORDER BY runtime LIMIT 1)
			UNION ALL
			SELECT (SELECT t.runtime FROM threads t WHERE t.runtime > found.name ORDER BY t.runtime LIMIT 1), n + 1
			FROM found WHERE found.name IS NOT NULL AND n < $2
		), names AS (SELECT name, n FROM found WHERE name IS NOT NULL), ` + storeFound
	storeFound = `stored AS (
			INSERT INTO known_names (kind, name, id)
			SELECT $3, name, botcore_name_id((SELECT page_key FROM installation), $3, name) FROM names
			WHERE NOT EXISTS (SELECT FROM known_names k WHERE k.kind = $3 AND k.name = names.name) ORDER BY n
			ON CONFLICT DO NOTHING
		)
		SELECT count(*), coalesce((SELECT name FROM names ORDER BY n DESC LIMIT 1), '') FROM names`
)

// knowAtOnce is how many names one transaction stores. Whoever creates a thread with one
// of them waits until it is over.
const knowAtOnce = 1000

// knowThreadsSQLite does the same for all names.
const knowThreadsSQLite = `WITH RECURSIVE found (scope) AS (
		SELECT min(scope) FROM threads
		UNION ALL
		SELECT (SELECT min(t.scope) FROM threads t WHERE t.scope >= substr(found.scope, 1, instr(found.scope, '/') - 1) || '0')
		FROM found WHERE found.scope IS NOT NULL
	)
	INSERT INTO known_names (kind, name) SELECT 'tenant', substr(scope, 1, instr(scope, '/') - 1) FROM found WHERE scope IS NOT NULL
	ON CONFLICT DO NOTHING;
	WITH RECURSIVE found (name) AS (
		SELECT min(runtime) FROM threads
		UNION ALL
		SELECT (SELECT min(t.runtime) FROM threads t WHERE t.runtime > found.name)
		FROM found WHERE found.name IS NOT NULL
	)
	INSERT INTO known_names (kind, name) SELECT 'runtime', name FROM found WHERE name IS NOT NULL
	ON CONFLICT DO NOTHING`

// runtimesVersion is the version that has known_runtimes. storeRuntimesPostgres comes
// after the first part of its migration, and before the version is written down.
const runtimesVersion = 103

// TenantKeyPostgres is known_runtimes.tenant_key for a tenant.
func TenantKeyPostgres(tenant string) string {
	return `encode(substr(sha256(convert_to(` + tenant + `, 'UTF8')), 1, 16), 'hex')::uuid`
}

// knowPairs stores the tenants with their runtimes of so many threads, from an id on, and
// returns how many threads there were and the id of the last.
var knowPairs = `WITH walked AS MATERIALIZED (SELECT id, tenant, runtime FROM threads WHERE id >= $1 ORDER BY id LIMIT $2),
	stored AS (
		INSERT INTO known_runtimes (tenant_key, runtime)
		SELECT ` + TenantKeyPostgres("tenant") + ` AS of, runtime FROM (SELECT DISTINCT tenant, runtime FROM walked) w
		ORDER BY of, runtime COLLATE "C"
		ON CONFLICT DO NOTHING
	)
	SELECT count(*), coalesce((SELECT id::text FROM walked ORDER BY id DESC LIMIT 1), '') FROM walked`

// walkAtOnce is how many threads one transaction goes through. It has at most as many
// new rows. Whoever creates a thread that needs one of them waits until it is over.
const walkAtOnce = 1000

// storeRuntimesPostgres stores the runtimes that the threads of each tenant have. The
// trigger is there already, so it misses none that comes meanwhile.
func storeRuntimesPostgres(ctx context.Context, conn PostgresBeginner) error {
	from := "00000000-0000-0000-0000-000000000000"
	for n := walkAtOnce; n == walkAtOnce; {
		if err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, knowPairs, from, walkAtOnce).Scan(&n, &from)
		}); err != nil {
			return fmt.Errorf("store the runtimes of each tenant: %w", err)
		}
	}
	return nil
}

// namesAtOnce is how many names one transaction checks.
const namesAtOnce = 5000

const (
	readNames = `SELECT kind, name, coalesce(id, '') FROM known_names WHERE (kind, name) > ($1, $2) ORDER BY kind, name LIMIT $3`
	storeID   = `UPDATE known_names SET id = $3 WHERE kind = $1 AND name = $2`
)

// namePlace is the last name that was checked. The zero value is before the first one.
type namePlace struct {
	kind model.NameKind
	name string
}

// wrongID is a name that needs an identifier.
type wrongID struct {
	namePlace
	id string
}

// checkIDs reads some names after a place, and returns the next place and the names
// whose identifier isn't the right one. After the last name, more is false.
func checkIDs(ids *model.NameIDs, after namePlace, read func(after namePlace, each func(kind model.NameKind, name, id string)) error) (_ namePlace, wrong []wrongID, more bool, _ error) {
	n := 0
	err := read(after, func(kind model.NameKind, name, id string) {
		n++
		after = namePlace{kind, name}
		if right := ids.Of(kind, name); id != right {
			wrong = append(wrong, wrongID{after, right})
		}
	})
	return after, wrong, n == namesAtOnce, err
}

func storeNamesPostgres(ctx context.Context, conn PostgresBeginner) error {
	for _, know := range []struct {
		query, after string // to begin the next one with
		kind         model.NameKind
	}{{knowTenants, "0", model.NameTenant}, {knowRuntimes, "", model.NameRuntime}} {
		var from string
		for n := knowAtOnce; n == knowAtOnce; {
			var last string
			if err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
				return tx.QueryRow(ctx, know.query, from, knowAtOnce, string(know.kind)).Scan(&n, &last)
			}); err != nil {
				return fmt.Errorf("store the names of tenants and runtimes: %w", err)
			}
			from = last + know.after
		}
	}
	var at namePlace
	var ids *model.NameIDs
	for more := true; more; {
		next := at
		// Whoever creates a thread meanwhile only reads what is there, and needs
		// nothing of what this has locked.
		err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) (err error) {
			if ids == nil {
				var key []byte
				if err := tx.QueryRow(ctx, PageKeyQuery).Scan(&key); err != nil {
					return err
				}
				ids = model.NewNameIDs(key)
			}
			var wrong []wrongID
			next, wrong, more, err = checkIDs(ids, at, func(after namePlace, each func(model.NameKind, string, string)) error {
				rows, err := tx.Query(ctx, readNames, string(after.kind), after.name, namesAtOnce)
				if err != nil {
					return err
				}
				var kind, name, id string
				_, err = pgx.ForEachRow(rows, []any{&kind, &name, &id}, func() error {
					each(model.NameKind(kind), name, id)
					return nil
				})
				return err
			})
			if err != nil || len(wrong) == 0 {
				return err
			}
			b := &pgx.Batch{}
			for _, w := range wrong {
				b.Queue(storeID, string(w.kind), w.name, w.id)
			}
			return tx.SendBatch(ctx, b).Close()
		})
		if err != nil {
			return fmt.Errorf("store the identifiers of tenants and runtimes: %w", err)
		}
		at = next
	}
	return nil
}

func storeNamesSQLite(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, knowThreadsSQLite); err != nil {
		return err
	}
	var key []byte
	if err := tx.QueryRowContext(ctx, PageKeyQuery).Scan(&key); err != nil {
		return err
	}
	ids := model.NewNameIDs(key)
	var at namePlace
	for more := true; more; {
		var wrong []wrongID
		var err error
		at, wrong, more, err = checkIDs(ids, at, func(after namePlace, each func(model.NameKind, string, string)) error {
			rows, err := tx.QueryContext(ctx, readNames, string(after.kind), after.name, namesAtOnce)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var kind, name, id string
				if err := rows.Scan(&kind, &name, &id); err != nil {
					return err
				}
				each(model.NameKind(kind), name, id)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		for _, w := range wrong {
			if _, err := tx.ExecContext(ctx, storeID, string(w.kind), w.name, w.id); err != nil {
				return err
			}
		}
	}
	return nil
}
