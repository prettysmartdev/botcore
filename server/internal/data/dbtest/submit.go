package dbtest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Submit is Store.Submit for a test that wants to know what became of the input.
// If it has to wait in the inbox, this moves what is there until it is decided.
func Submit(ctx context.Context, s store.Store, thread string, in store.Submission) (store.Submitted, error) {
	own, _, err := s.Submit(ctx, thread, in)
	for wait := time.Millisecond; err == nil && own.Turn.Status == model.TurnPending; wait = min(2*wait, 50*time.Millisecond) {
		if _, err := s.MoveInbox(ctx, thread, store.MoveRows); err != nil && !errors.Is(err, store.ErrLocked) {
			return own, err
		}
		decided, err := s.Decisions(ctx, []string{own.ID})
		if err != nil {
			return own, err
		}
		if d, ok := decided[own.ID]; ok {
			return d, d.Refused
		}
		select {
		case <-ctx.Done():
			return own, ctx.Err()
		case <-time.After(wait):
		}
	}
	return own, err
}

// Room is a store.Submission's Room that counts each time. So the limit is exact
// for submits that come one after the other.
func Room(most int) func(context.Context, string, store.CountTenant) error {
	return func(ctx context.Context, tenant string, count store.CountTenant) error {
		n, err := count(ctx, most)
		if err == nil && n >= most {
			err = fmt.Errorf("%w: tenant %s has %d turns that have not ended, and the most is %d", model.ErrBusy, tenant, n, most)
		}
		return err
	}
}
