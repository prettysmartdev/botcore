package postgres

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// PutBot implements store.Store.
func (s *Store) PutBot(ctx context.Context, name, runtime string, refs map[string]string) (model.Bot, bool, error) {
	return ops.PutBot(ctx, s.opsTx, name, runtime, refs)
}

// GetBot implements store.Store.
func (s *Store) GetBot(ctx context.Context, name string, version int) (model.Bot, error) {
	b, err := ops.ReadBot(ctx, s.reader(), name, version)
	return b, dbErr(ctx, err)
}
