package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// What is counted when it happens. About what is stored, that is after the commit.

// TurnRan records how long a turn took from its first start to its end.
func (m *Metrics) TurnRan(ctx context.Context, tenant, runtime string, took time.Duration) {
	if m == nil {
		return
	}
	m.turnRun.Record(ctx, took.Seconds(), m.labels(tenant, m.runtime(runtime)))
}

// TurnLost counts a turn whose runner is gone, once it is clear what becomes of the
// turn. outcome is LostTakenOver, LostFailed or LostCancelled.
func (m *Metrics) TurnLost(ctx context.Context, tenant, runtime, outcome string) {
	if m == nil {
		return
	}
	m.turnsLost.Add(ctx, 1, m.labels(tenant, m.runtime(runtime), attribute.String(LabelOutcome, outcome)))
}

// TenantLimit says how many unfinished turns a tenant may have.
func (m *Metrics) TenantLimit(ctx context.Context, most int) {
	if m == nil {
		return
	}
	m.tenantLimit.Record(ctx, int64(most))
}

// Busy counts a submit that was refused. limit is LimitThread or LimitTenant.
func (m *Metrics) Busy(ctx context.Context, limit string) {
	if m == nil {
		return
	}
	add(ctx, m.busy, LabelLimit, limit)
}

// StepBegun counts an attempt at a step whose work a runner does.
func (m *Metrics) StepBegun(ctx context.Context, runtime, effect string) {
	if m == nil {
		return
	}
	m.stepAttempts.Add(ctx, 1, metric.WithAttributes(m.runtime(runtime), attribute.String(LabelEffect, effect)))
}

// StepEnded counts a step that has its outcome: a model.StepState that is final.
// kind is one of model.StepKind, and effect "none" for all but a step that a runner
// runs.
func (m *Metrics) StepEnded(ctx context.Context, runtime, kind, effect, outcome string) {
	if m == nil {
		return
	}
	m.steps.Add(ctx, 1, metric.WithAttributes(m.runtime(runtime), attribute.String(LabelKind, kind),
		attribute.String(LabelEffect, effect), attribute.String(LabelOutcome, outcome)))
}

// Claimed counts a claim. owner is OwnerRunner or OwnerEngine.
func (m *Metrics) Claimed(ctx context.Context, owner string) {
	if m == nil {
		return
	}
	add(ctx, m.claims, LabelOwner, owner)
}

// Renewal counts a lease in a heartbeat. outcome is Renewed, NotRenewed or LeaseLost.
func (m *Metrics) Renewal(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	add(ctx, m.renewals, LabelOutcome, outcome)
}

// WriteRefused counts a write whose lease was lost.
func (m *Metrics) WriteRefused(ctx context.Context) {
	if m == nil {
		return
	}
	m.refusedWrites.Add(ctx, 1)
}

// RunnerDropped counts a stream that this instance ended. reason is DroppedLease or
// DroppedStream.
func (m *Metrics) RunnerDropped(ctx context.Context, reason string) {
	if m == nil {
		return
	}
	add(ctx, m.runnersDropped, LabelReason, reason)
}

// Delivered records how old an event was when a live reader had it. A clock that is
// behind the database's makes that less than nothing, which counts as nothing.
func (m *Metrics) Delivered(ctx context.Context, lag time.Duration) {
	if m == nil {
		return
	}
	m.feedLag.Record(ctx, max(lag, 0).Seconds())
}

// FeedRead counts a read of the feed. kind is ReadShared or ReadSingle.
func (m *Metrics) FeedRead(ctx context.Context, kind string) {
	if m == nil {
		return
	}
	add(ctx, m.feedReads, LabelKind, kind)
}

// ReaderBehind counts a live reader that was too slow.
func (m *Metrics) ReaderBehind(ctx context.Context) {
	if m == nil {
		return
	}
	m.feedBehind.Add(ctx, 1)
}

// TextDropped counts steps whose early text was dropped. reason is DroppedReader,
// DroppedStore, DroppedLate, DroppedUnknown or DroppedGeneration.
func (m *Metrics) TextDropped(ctx context.Context, reason string, steps int) {
	if m == nil {
		return
	}
	m.feedDropped.Add(ctx, int64(steps), metric.WithAttributes(attribute.String(LabelReason, reason)))
}

// GenerationRaised counts a raise that nobody asked for.
func (m *Metrics) GenerationRaised(ctx context.Context) {
	if m == nil {
		return
	}
	m.raises.Add(ctx, 1)
}

// InboxMoved counts a submit that was decided. outcome is one of the constants that
// begin with Move.
func (m *Metrics) InboxMoved(ctx context.Context, origin, outcome string) {
	if m == nil {
		return
	}
	m.inboxMoves.Add(ctx, 1, metric.WithAttributes(attribute.String(LabelOrigin, origin), attribute.String(LabelOutcome, outcome)))
}

// InboxLocked counts a thread whose submits had to wait.
func (m *Metrics) InboxLocked(ctx context.Context) {
	if m == nil {
		return
	}
	m.inboxSkips.Add(ctx, 1)
}

// OutboxSent counts a try to send a job. outcome is SendAccepted or SendFailed.
func (m *Metrics) OutboxSent(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	add(ctx, m.outboxSends, LabelOutcome, outcome)
}

// BusSent counts a message to the other instances, and its bytes.
func (m *Metrics) BusSent(ctx context.Context, bytes int) {
	if m == nil {
		return
	}
	m.busSent.Add(ctx, 1)
	m.busSentBytes.Add(ctx, int64(bytes))
}

// BusReceived counts a message from another instance, and its bytes.
func (m *Metrics) BusReceived(ctx context.Context, bytes int) {
	if m == nil {
		return
	}
	m.busReceived.Add(ctx, 1)
	m.busReceivedBytes.Add(ctx, int64(bytes))
}

// BusDropped counts a message of the bus that was not used. reason is BusStranger
// or BusUnreadable.
func (m *Metrics) BusDropped(ctx context.Context, reason string) {
	if m == nil {
		return
	}
	add(ctx, m.busDropped, LabelReason, reason)
}

// BusReconnected says that the instance hears the others again.
func (m *Metrics) BusReconnected(ctx context.Context) {
	if m == nil {
		return
	}
	m.busReconnect.Add(ctx, 1)
}

// BusFellBack says that it doesn't any more.
func (m *Metrics) BusFellBack(ctx context.Context) {
	if m == nil {
		return
	}
	m.busFallback.Add(ctx, 1)
}

// Transaction records how long a write under a lease had its threads.
func (m *Metrics) Transaction(ctx context.Context, took time.Duration) {
	if m == nil {
		return
	}
	m.transactions.Record(ctx, took.Seconds())
}

// LockWait records how long it waited for them.
func (m *Metrics) LockWait(ctx context.Context, waited time.Duration) {
	if m == nil {
		return
	}
	m.lockWaits.Record(ctx, waited.Seconds())
}

// Unavailable counts a call that failed so. cause is one of the constants that begin
// with Cause.
func (m *Metrics) Unavailable(ctx context.Context, cause string) {
	if m == nil {
		return
	}
	add(ctx, m.unavailable, LabelCause, cause)
}

// add counts one under one label.
func add(ctx context.Context, c metric.Int64Counter, label, value string) {
	c.Add(ctx, 1, metric.WithAttributes(attribute.String(label, value)))
}
