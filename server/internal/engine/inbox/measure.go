package inbox

import (
	"cmp"
	"context"
	"errors"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// took counts a row that was decided.
func (b *Inbox) took(ctx context.Context, d store.Submitted) {
	d.Origin = cmp.Or(d.Origin, store.OriginAPI) // a repeat that needed no row has none
	outcome := telemetry.MoveQueued
	switch {
	case d.Refused != nil:
		b.refusal(ctx, d.Origin, d.Refused)
		return
	case !d.Created:
		outcome = telemetry.MoveRepeated
	case d.Steered:
		outcome = telemetry.MoveSteered
	}
	b.o.Metrics.InboxMoved(ctx, d.Origin, outcome)
}

// refused counts a submit whose row was decided at once, and not in its favour. The
// error says so if it is about the submit.
func (b *Inbox) refused(ctx context.Context, err error) { b.refusal(ctx, store.OriginAPI, err) }

func (b *Inbox) refusal(ctx context.Context, origin string, why error) {
	switch {
	case errors.Is(why, model.ErrBusy):
		b.o.Metrics.InboxMoved(ctx, origin, telemetry.MoveBusy)
	case errors.Is(why, model.ErrNotFound):
		b.o.Metrics.InboxMoved(ctx, origin, telemetry.MoveNoThread)
	}
}

// locked counts a thread whose rows had to stay because it was locked.
func (b *Inbox) locked(ctx context.Context, err error) {
	if errors.Is(err, store.ErrLocked) {
		b.o.Metrics.InboxLocked(ctx)
	}
}
