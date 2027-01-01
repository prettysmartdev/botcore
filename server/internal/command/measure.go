package command

import (
	"context"
	"errors"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/names"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// observers makes what records the metrics and the spans.
func observers(ids *names.IDs, cfg config.Config, o AppOptions) (*telemetry.Metrics, *telemetry.Tracer, error) {
	metrics, err := telemetry.NewMetrics(o.MeterProvider, !cfg.NoTenantLabels, ids)
	return metrics, telemetry.NewTracer(o.TracerProvider, cfg.TraceBackground, ids), err
}

// counted counts e, which was made of err, if it says that botcore is unavailable.
func counted(ctx context.Context, m *telemetry.Metrics, err error, e *Error) *Error {
	if e == nil || e.Code != CodeUnavailable || errors.As(err, new(*Error)) { // that one was counted where it was made
		return e
	}
	m.Unavailable(ctx, causeOf(err))
	return e
}

// causeOf goes through the errors in the order of errorFrom.
func causeOf(err error) string {
	for _, c := range []struct {
		err   error
		cause string
	}{
		{store.ErrNoWriteLock, telemetry.CauseWriteLock},
		{inbox.ErrNotInTime, telemetry.CauseNotInTime},
		{inbox.ErrStopping, telemetry.CauseStopping},
		{inbox.ErrUnknown, telemetry.CauseUnknown},
		{store.ErrNoConnection, telemetry.CauseNoConnection},
		{store.ErrThreadsLocked, telemetry.CauseThreadLocked},
		{model.ErrUnavailable, telemetry.CauseDatabase},
	} {
		if errors.Is(err, c.err) {
			return c.cause
		}
	}
	return telemetry.CauseCutShort
}

// watchedRoom also says which limit a refusal is about: the thread's, unless room found
// none for the tenant.
func watchedRoom(room func(context.Context, string, store.CountTenant) error) (watched func(context.Context, string, store.CountTenant) error, limit *string) {
	limit = new(string)
	*limit = telemetry.LimitThread
	return func(ctx context.Context, tenant string, count store.CountTenant) error {
		err := room(ctx, tenant, count)
		if errors.Is(err, model.ErrBusy) {
			*limit = telemetry.LimitTenant
		}
		return err
	}, limit
}

// busy counts a submit that failed because of a limit. limit is nil without metrics.
func (c *Commands) busy(ctx context.Context, limit *string, err error) {
	if limit != nil && errors.Is(err, model.ErrBusy) {
		c.o.metrics.Busy(ctx, *limit)
	}
}
