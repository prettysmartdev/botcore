package postgres_test

import (
	"errors"
	"testing"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// The mover leaves a thread that is locked alone, and says so.
func TestMoveInboxOfLockedThread(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ok(db.Migrate(ctx))
	s := db.Store
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	ok(err)
	ok(db.InTx(ctx, func(tx driver.Tx) error { _, err := s.SubmitIn(ctx, tx, th.ID, store.Submission{}); return err }))
	ok(db.InTx(ctx, func(tx driver.Tx) error {
		ok(dbtest.ExecTx(ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, th.ID))
		if moved, err := s.MoveInbox(ctx, th.ID, 10); len(moved) != 0 || !errors.Is(err, store.ErrLocked) || !errors.Is(err, model.ErrUnavailable) {
			t.Errorf("moved %d rows of a locked thread, %v; want none and ErrLocked", len(moved), err)
		}
		return nil
	}))
	if moved, err := s.MoveInbox(ctx, th.ID, 10); err != nil || len(moved) != 1 {
		t.Errorf("moved %d rows afterwards, %v; want 1", len(moved), err)
	}
}
