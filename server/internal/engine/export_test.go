package engine

import (
	"cmp"
	"log/slog"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Filled sets what a test leaves out to what botcore uses. It logs nothing by
// default.
func Filled(o Options) Options {
	o.LeaseTTL, o.SweepInterval = cmp.Or(o.LeaseTTL, 30*time.Second), cmp.Or(o.SweepInterval, time.Second)
	o.Workers, o.MaxAttempts = cmp.Or(o.Workers, 8), cmp.Or(o.MaxAttempts, 5)
	o.Tree = cmp.Or(o.Tree, model.DefaultTreeLimits)
	o.AskHoldLimit = cmp.Or(o.AskHoldLimit, 15*time.Minute)
	o.DeletionRedelivery, o.OutboxRedelivery = cmp.Or(o.DeletionRedelivery, time.Minute), cmp.Or(o.OutboxRedelivery, time.Minute)
	o.PollInterval, o.NoRunnerAfter = cmp.Or(o.PollInterval, time.Second), cmp.Or(o.NoRunnerAfter, 10*time.Second)
	o.Tuning = cmp.Or(o.Tuning, config.Tuned())
	o.Logger = cmp.Or(o.Logger, slog.New(slog.DiscardHandler))
	return o
}
