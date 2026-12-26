package command

import (
	"context"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// errInstallationKey says that no metrics or spans can be had, because the key that
// their identifiers of tenants and runtimes are made with can't be read.
var errInstallationKey = errors.New("read the key of the installation for the metrics and the traces")

// observers makes what records the metrics and the spans. It reads the key of the
// installation if there is any of the two.
func observers(ctx context.Context, i *installation, cfg config.Config, o AppOptions) (*telemetry.Metrics, *telemetry.Tracer, error) {
	if o.MeterProvider == nil && o.TracerProvider == nil {
		return nil, nil, nil
	}
	ctx, cancel := store.Within(ctx)
	defer cancel()
	key, err := i.get(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errInstallationKey, err)
	}
	metrics, err := telemetry.NewMetrics(o.MeterProvider, !cfg.NoTenantLabels, key.ids)
	return metrics, telemetry.NewTracer(o.TracerProvider, cfg.TraceBackground, key.ids), err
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
