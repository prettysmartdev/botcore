package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// PutBot implements store.Store.
func (s *Store) PutBot(ctx context.Context, name, runtime string, refs map[string]string) (model.Bot, bool, error) {
	if name == "" || runtime == "" {
		return model.Bot{}, false, fmt.Errorf("%w: a bot needs a name and a runtime", model.ErrInvalid)
	}
	if err := checkRefs(refs); err != nil {
		return model.Bot{}, false, err
	}
	if refs == nil {
		refs = map[string]string{}
	}
	for {
		var out model.Bot
		var created bool
		err := s.inTx(ctx, func(t *txn) error {
			newest, err := readBot(ctx, t, name, 0)
			if err != nil && !errors.Is(err, model.ErrNotFound) {
				return err
			}
			if err == nil && newest.Runtime == runtime && maps.Equal(newest.Refs, refs) {
				out = newest
				return nil
			}
			out, created = model.Bot{Name: name, Version: newest.Version + 1, Runtime: runtime, Refs: refs}, true
			_, err = t.Exec(ctx, `INSERT INTO bots (name, version, runtime, refs) VALUES ($1, $2, $3, $4)`,
				out.Name, out.Version, out.Runtime, out.Refs)
			return err
		})
		if isUnique(err, "bots_pkey") {
			continue // somebody else stored this version first; compare with theirs
		}
		if err != nil {
			return model.Bot{}, false, err
		}
		return out, created, nil
	}
}

// GetBot implements store.Store.
func (s *Store) GetBot(ctx context.Context, name string, version int) (model.Bot, error) {
	b, err := readBot(ctx, s.pool, name, version)
	return b, dbErr(ctx, err)
}

// readBot reads one version of a bot, or with 0 the newest.
func readBot(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, name string, version int) (model.Bot, error) {
	b := model.Bot{Name: name}
	err := q.QueryRow(ctx, `SELECT version, runtime, refs FROM bots
		WHERE name = $1 AND ($2::bigint = 0 OR version = $2::bigint)
		ORDER BY version DESC LIMIT 1`, name, version).Scan(&b.Version, &b.Runtime, &b.Refs)
	if errors.Is(err, pgx.ErrNoRows) {
		if version != 0 {
			return model.Bot{}, fmt.Errorf("%w: there is no version %d of bot %q", model.ErrNotFound, version, name)
		}
		return model.Bot{}, notFound("bot", name)
	}
	return b, err
}
