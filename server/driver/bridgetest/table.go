package bridgetest

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// Table is a bridge to a stand-in for an app's job queue: a plain table in
// botcore's database. It can take part in the store's transactions like
// pg-boss, or act like a queue that knows nothing of them. It is for tests and
// keeps the contract honest until there is a real bridge.
type Table struct {
	db     *dbtest.Conn
	shares bool
}

// OpenTable opens the queue in the database that the URL names, and makes the
// table if it isn't there. The caller closes it.
func OpenTable(ctx context.Context, databaseURL string, sharesTx bool) (*Table, error) {
	db, err := dbtest.Dial(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if err := db.InTx(ctx, func(tx driver.Tx) error {
		return dbtest.ExecTx(ctx, tx, `CREATE TABLE IF NOT EXISTS app_jobs
			(id text PRIMARY KEY, n bigint NOT NULL, queue text NOT NULL, kind text NOT NULL, data text NOT NULL)`)
	}); err != nil {
		db.Close()
		return nil, err
	}
	return &Table{db: db, shares: sharesTx}, nil
}

// Close closes the table's connections.
func (q *Table) Close() { q.db.Close() }

// Info implements driver.Bridge.
func (q *Table) Info() driver.BridgeInfo {
	return driver.BridgeInfo{Name: "table", SharesTx: q.shares}
}

// Send implements driver.Bridge.
func (q *Table) Send(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error {
	if (tx != nil) != q.shares {
		return fmt.Errorf("a bridge with SharesTx %v was given the transaction %v", q.shares, tx)
	}
	if q.shares {
		return insert(ctx, tx, queue, j)
	}
	return q.db.InTx(ctx, func(tx driver.Tx) error { return insert(ctx, tx, queue, j) })
}

func insert(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error {
	return dbtest.ExecTx(ctx, tx, `INSERT INTO app_jobs (id, n, queue, kind, data)
		SELECT $1, coalesce(max(n), 0) + 1, $2, $3, $4 FROM app_jobs WHERE true
		ON CONFLICT (id) DO NOTHING`, j.ID, queue, j.Kind, string(j.Data))
}

func remove(ctx context.Context, tx driver.Tx, id string) error {
	return dbtest.ExecTx(ctx, tx, `DELETE FROM app_jobs WHERE id = $1`, id)
}

// Receive implements driver.Bridge. It hands out one job at a time, and one
// that fails keeps its place.
func (q *Table) Receive(ctx context.Context, queue string, fn driver.OnJob) error {
	for ctx.Err() == nil {
		if q.receive(ctx, queue, fn) == nil {
			continue
		}
		select { // the queue is empty, or the job failed
		case <-ctx.Done():
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

func (q *Table) receive(ctx context.Context, queue string, fn driver.OnJob) error {
	if q.shares {
		return q.db.InTx(ctx, func(tx driver.Tx) error {
			j, err := q.first(ctx, tx, queue)
			if err != nil {
				return err
			}
			if err := fn(ctx, tx, j); err != nil {
				return err
			}
			return remove(ctx, tx, j.ID)
		})
	}
	var j driver.Job
	if err := q.db.InTx(ctx, func(tx driver.Tx) (err error) { j, err = q.first(ctx, tx, queue); return err }); err != nil {
		return err
	}
	if err := fn(ctx, nil, j); err != nil {
		return err
	}
	return q.db.InTx(ctx, func(tx driver.Tx) error { return remove(ctx, tx, j.ID) })
}

func (q *Table) first(ctx context.Context, tx driver.Tx, queue string) (driver.Job, error) {
	query := `SELECT id, kind, data FROM app_jobs WHERE queue = $1 ORDER BY n, id LIMIT 1`
	if q.db.Postgres() {
		query += ` FOR UPDATE SKIP LOCKED`
	}
	var j driver.Job
	var data string
	err := dbtest.RowTx(ctx, tx, []any{&j.ID, &j.Kind, &data}, query, queue)
	j.Data = json.RawMessage(data)
	return j, err
}

// Put implements App.
func (q *Table) Put(ctx context.Context, queue string, data json.RawMessage) (string, error) {
	id := rand.Text()
	return id, q.db.InTx(ctx, func(tx driver.Tx) error {
		return insert(ctx, tx, queue, driver.Job{ID: id, Data: data})
	})
}

// Jobs implements App.
func (q *Table) Jobs(ctx context.Context, queue string) ([]driver.Job, error) {
	var out []driver.Job
	err := q.db.InTx(ctx, func(tx driver.Tx) error {
		for {
			var j driver.Job
			var data string
			err := dbtest.RowTx(ctx, tx, []any{&j.ID, &j.Kind, &data},
				`SELECT id, kind, data FROM app_jobs WHERE queue = $1 ORDER BY n, id LIMIT 1 OFFSET $2`, queue, len(out))
			if errors.Is(err, dbtest.ErrNoRow) {
				return nil
			}
			if err != nil {
				return err
			}
			j.Data = json.RawMessage(data)
			out = append(out, j)
		}
	})
	return out, err
}
