package telemetry

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// What is read with each scrape. Reading asks nobody and waits for nothing: what
// comes from the database is what somebody has asked it for a moment ago.

// Instance is how it stands with one instance.
type Instance struct {
	Runners int
	// Slots is how many threads they can have at once, and SlotsInUse how many they
	// have. That is nil while it isn't known.
	Slots      int
	SlotsInUse *int
	// Live and Behind are subscriptions.
	Live, Behind int
	Listening    bool // on the bus
	// BusAlive is how many instances the database lists as alive, and BusConnected
	// how many of them this one hears. Both are 0 on a bus that can't tell, which
	// then has no such series.
	BusAlive, BusConnected int
}

// Database is how it stands with the database that all instances share.
type Database struct {
	// Unfinished are the turns that haven't ended, and Ready is how long the oldest
	// ready thread has waited. No tenant is there twice, and an empty one stands for
	// all that have no entry of their own. These are identifiers already and not names.
	Unfinished []TenantTurns
	Ready      []TenantAge
	// Runtimes is what each runtime has to do. An empty one is as an empty tenant.
	Runtimes   []RuntimeLoad
	Inbox      Backlog
	Outbox     Backlog
	Generation int64
	// FeedHeld is the age of the oldest transaction that may store events, or zero if
	// there is none. It is nil if the database has no such thing or doesn't tell.
	FeedHeld *time.Duration
}

// TenantTurns are a tenant's turns with a status.
type TenantTurns struct {
	Tenant, Status string
	Turns          int
}

// TenantAge is how long something of a tenant's has waited.
type TenantAge struct {
	Tenant string
	Age    time.Duration
}

// RuntimeLoad is how many threads of a runtime wait for a runner, how long the first
// has, and how many have one.
type RuntimeLoad struct {
	Runtime string
	Ready   int
	Oldest  time.Duration // zero if none is ready
	Running int
}

// Backlog is what waits somewhere.
type Backlog struct {
	Rows   int
	Oldest time.Duration // zero without rows
}

// mostTenants is how many tenants have series of their own in the metrics that come
// from the database. With each status, that stays below the 2000 series that a metric
// can have. What is over that would end up in one series whose number means nothing.
const mostTenants = 600

// MostTenants is how many tenants Database may name. It is zero without tenant
// labels.
func (m *Metrics) MostTenants(context.Context) int {
	if m == nil || !m.tenants {
		return 0
	}
	return mostTenants
}

// Observe reads the two with each scrape, until stop is called. database returns nil
// if nothing is known: then there are no series, rather than old ones.
func (m *Metrics) Observe(instance func() Instance, database func() *Database) (stop func(), err error) {
	if m == nil {
		return func() {}, nil
	}
	here, err := m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		m.observeInstance(o, instance())
		return nil
	}, m.runners, m.slots, m.slotsInUse, m.feedReaders, m.busListening, m.busConnected, m.busAlive)
	if err != nil {
		return nil, err
	}
	shared, err := m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if d := database(); d != nil {
			m.observeDatabase(o, d)
		}
		return nil
	}, m.unfinished, m.oldestReady, m.runtimeReady, m.runtimeOldest, m.runtimeRunning, m.inboxRows, m.inboxOldest, m.outboxRows, m.outboxOldest, m.generation, m.feedHeld)
	if err != nil {
		return nil, errors.Join(err, here.Unregister())
	}
	return func() { _, _ = here.Unregister(), shared.Unregister() }, nil
}

func (m *Metrics) observeInstance(o metric.Observer, i Instance) {
	o.ObserveInt64(m.runners, int64(i.Runners))
	o.ObserveInt64(m.slots, int64(i.Slots))
	if i.SlotsInUse != nil {
		o.ObserveInt64(m.slotsInUse, int64(*i.SlotsInUse))
	}
	o.ObserveInt64(m.feedReaders, int64(i.Live), metric.WithAttributes(attribute.String(LabelState, "live")))
	o.ObserveInt64(m.feedReaders, int64(i.Behind), metric.WithAttributes(attribute.String(LabelState, "behind")))
	listening := int64(0)
	if i.Listening {
		listening = 1
	}
	o.ObserveInt64(m.busListening, listening)
	if i.BusAlive > 0 {
		o.ObserveInt64(m.busConnected, int64(i.BusConnected))
		o.ObserveInt64(m.busAlive, int64(i.BusAlive))
	}
}

func (m *Metrics) observeDatabase(o metric.Observer, d *Database) {
	for _, t := range d.Unfinished {
		o.ObserveInt64(m.unfinished, int64(t.Turns), m.labelsOf(t.Tenant, attribute.String(LabelStatus, t.Status)))
	}
	for _, t := range d.Ready {
		o.ObserveFloat64(m.oldestReady, t.Age.Seconds(), m.labelsOf(t.Tenant))
	}
	for _, l := range d.Runtimes {
		of := metric.WithAttributes(runtimeID(l.Runtime))
		o.ObserveInt64(m.runtimeReady, int64(l.Ready), of)
		o.ObserveFloat64(m.runtimeOldest, l.Oldest.Seconds(), of)
		o.ObserveInt64(m.runtimeRunning, int64(l.Running), of)
	}
	o.ObserveInt64(m.inboxRows, int64(d.Inbox.Rows))
	o.ObserveFloat64(m.inboxOldest, d.Inbox.Oldest.Seconds())
	o.ObserveInt64(m.outboxRows, int64(d.Outbox.Rows))
	o.ObserveFloat64(m.outboxOldest, d.Outbox.Oldest.Seconds())
	o.ObserveInt64(m.generation, d.Generation)
	if d.FeedHeld != nil {
		o.ObserveFloat64(m.feedHeld, d.FeedHeld.Seconds())
	}
}
