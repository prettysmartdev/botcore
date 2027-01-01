package telemetry

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// Metrics records what happens. A nil one is off.
type Metrics struct {
	meter   metric.Meter
	tenants bool // whether there are tenant labels
	ids     IDs

	turnsSubmitted metric.Int64Counter
	turnsStarted   metric.Int64Counter
	turnsEnded     metric.Int64Counter
	turnQueue      metric.Float64Histogram
	turnRun        metric.Float64Histogram
	turnsLost      metric.Int64Counter
	unfinished     metric.Int64ObservableGauge
	oldestReady    metric.Float64ObservableGauge
	runtimeReady   metric.Int64ObservableGauge
	runtimeOldest  metric.Float64ObservableGauge
	runtimeRunning metric.Int64ObservableGauge
	tenantLimit    metric.Int64Gauge
	busy           metric.Int64Counter

	stepAttempts metric.Int64Counter
	steps        metric.Int64Counter

	claims         metric.Int64Counter
	renewals       metric.Int64Counter
	refusedWrites  metric.Int64Counter
	runnersDropped metric.Int64Counter
	runners        metric.Int64ObservableGauge
	slots          metric.Int64ObservableGauge
	slotsInUse     metric.Int64ObservableGauge

	feedLag     metric.Float64Histogram
	feedHeld    metric.Float64ObservableGauge
	feedReads   metric.Int64Counter
	feedReaders metric.Int64ObservableGauge
	feedBehind  metric.Int64Counter
	feedDropped metric.Int64Counter
	generation  metric.Int64ObservableGauge
	raises      metric.Int64Counter

	inboxRows    metric.Int64ObservableGauge
	inboxOldest  metric.Float64ObservableGauge
	inboxMoves   metric.Int64Counter
	inboxSkips   metric.Int64Counter
	outboxRows   metric.Int64ObservableGauge
	outboxOldest metric.Float64ObservableGauge
	outboxSends  metric.Int64Counter

	calls    metric.Int64Counter
	outdated metric.Int64ObservableGauge

	busSent      metric.Int64Counter
	busReceived  metric.Int64Counter
	busReconnect metric.Int64Counter
	busFallback  metric.Int64Counter
	busListening metric.Int64ObservableGauge
	// Of a bus outside the database.
	busSentBytes     metric.Int64Counter
	busReceivedBytes metric.Int64Counter
	busDropped       metric.Int64Counter
	busConnected     metric.Int64ObservableGauge
	busAlive         metric.Int64ObservableGauge

	transactions metric.Float64Histogram
	lockWaits    metric.Float64Histogram
	unavailable  metric.Int64Counter

	connections        metric.Int64ObservableGauge
	connectionsMax     metric.Int64ObservableGauge
	connectionWaits    metric.Int64ObservableCounter
	connectionWaitTime metric.Float64ObservableCounter
}

// Kind is what sort of metric something is.
type Kind string

const (
	Counter   Kind = "counter"
	Gauge     Kind = "gauge"
	Histogram Kind = "histogram"
)

// Instrument describes one metric. The documentation and the dashboards go by it.
type Instrument struct {
	Name   string
	Kind   Kind
	Unit   string // as in UCUM: "s", "By", or "{turn}" for a count of turns
	Help   string
	Labels []string
	// Database says that it is about the whole database, so every instance reports
	// the same number. All others are about the one instance.
	Database bool
}

// The labels. Tenant is left out everywhere if the operator wants that. The values
// of Tenant and Runtime come from IDs alone, and those of all others are the
// constants here, model.TurnStatus, model.StepKind or the name of a pool.
const (
	LabelTenant  = "tenant_id"
	LabelRuntime = "runtime_id"
	LabelStatus  = "status"
	LabelOrigin  = "origin"
	LabelPool    = "pool"
	LabelState   = "state"
	LabelOutcome = "outcome"
	LabelKind    = "kind"
	LabelEffect  = "effect"
	LabelReason  = "reason"
	LabelLimit   = "limit"
	LabelCause   = "cause"
	LabelOwner   = "owner"
)

// Where a turn comes from, for LabelOrigin.
const (
	OriginAPI   = "api"   // a submit over the API
	OriginApp   = "app"   // a submit in an app's transaction, or a job of a bridge
	OriginChild = "child" // a spawn
	// OriginResult is what a child has to say to a parent that can't park, and
	// OriginSteer is input that came too late for the turn that it was to steer.
	OriginResult = "result"
	OriginSteer  = "steer"
)

// What became of a turn that lost its runner, for LabelOutcome.
const (
	LostTakenOver = "taken_over"
	LostFailed    = "failed"
	LostCancelled = "cancelled"
)

// Who claimed a thread, for LabelOwner.
const (
	OwnerRunner = "runner"
	OwnerEngine = "engine" // botcore itself, to end what needs no runner
)

// What a renewal of a lease came to, for LabelOutcome.
const (
	Renewed    = "renewed"
	NotRenewed = "not_renewed" // the lease still stands
	LeaseLost  = "lost"
)

// Why an instance ended a runner's stream, for LabelReason.
const (
	DroppedLease  = "lease"  // a lease of the runner ran out
	DroppedStream = "stream" // the stream took nothing any more
)

// What a call is, for LabelKind.
const (
	CallUnary  = "unary"
	CallStream = "stream"
)

// Who a read of the feed is for, for LabelKind.
const (
	ReadShared = "shared" // for all live readers together
	ReadSingle = "single" // for one that begins or is behind
)

// Why early text went to nobody, for LabelReason.
const (
	DroppedReader = "reader" // a reader was too slow
	DroppedStore  = "store"  // what came before is not stored yet, and it got too much
	// A piece came after its turn's end, after its thread went, or after its step
	// began again.
	DroppedLate = "late"
	// The instance can't tell whether one of these happened: it began to follow the
	// log after the piece was checked, or has forgotten.
	DroppedUnknown = "unknown"
	// The store has another generation than the piece.
	DroppedGeneration = "generation"

	// Why a message on the bus was not used. No instance of this installation
	// made it or it was changed on the way, or one did in a form that this version
	// doesn't know.
	BusStranger   = "stranger"
	BusUnreadable = "unreadable"
)

// What a submit came to, for LabelOutcome.
const (
	MoveQueued   = "queued"
	MoveSteered  = "steered"
	MoveRepeated = "repeated"
	MoveBusy     = "busy"
	MoveNoThread = "no_thread"
)

// What the sending of a job came to, for LabelOutcome.
const (
	SendAccepted = "accepted"
	SendFailed   = "failed" // and will be tried again
)

// The limits that make a call fail as busy, for LabelLimit.
const (
	LimitThread = "thread"
	LimitTenant = "tenant"
)

// Why a call was told that botcore is unavailable, for LabelCause.
const (
	CauseWriteLock    = "write_lock"
	CauseNotInTime    = "not_in_time"
	CauseStopping     = "stopping"
	CauseUnknown      = "unknown"
	CauseThreadLocked = "thread_locked"
	CauseNoConnection = "no_connection"
	CauseDatabase     = "database"
	CauseCutShort     = "cut_short"
)

// long are the buckets for times from a few milliseconds up to a day. A turn can
// wait for a runner, or for a person, for as long as that.
var long = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 7200, 86400}

// short are the buckets for what should take milliseconds, and is given up or
// worth an alert after some seconds.
var short = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

func (m *Metrics) build(b *builder) {
	m.turnsSubmitted = b.counter("botcore_turns_submitted_total", "{turn}",
		"Turns that got into the queue of a thread.", LabelTenant, LabelOrigin)
	m.turnsStarted = b.counter("botcore_turns_started_total", "{turn}",
		"Turns that a runner accepted, each time that one did.", LabelTenant, LabelRuntime)
	m.turnsEnded = b.counter("botcore_turns_ended_total", "{turn}",
		"Turns that ended, by how they did.", LabelTenant, LabelRuntime, LabelStatus)
	m.turnQueue = b.seconds("botcore_turn_queue_seconds", long,
		"How long turns were in the queue until they first started.", LabelTenant, LabelRuntime)
	m.turnRun = b.seconds("botcore_turn_run_seconds", long,
		"How long turns took from their first start to their end, parked time included.", LabelTenant, LabelRuntime)
	m.turnsLost = b.counter("botcore_turns_lost_total", "{turn}",
		"How often a running turn lost its runner, by what was done about it. One that a stopping runner handed back is in it if it failed, and also each time after the first 10 since the turn last parked.", LabelTenant, LabelRuntime, LabelOutcome)
	m.unfinished = ofDatabase(b, b.gauge("botcore_turns_unfinished", "{turn}",
		"Turns that have not ended.", LabelTenant, LabelStatus))
	m.oldestReady = ofDatabase(b, b.ageGauge("botcore_turn_oldest_ready_seconds",
		"How long the thread that has waited longest for a runner has done so.", LabelTenant))
	m.runtimeReady = ofDatabase(b, b.gauge("botcore_runtime_turns_ready", "{turn}",
		"Turns that a runner of the runtime could start now, one for each thread.", LabelRuntime))
	m.runtimeOldest = ofDatabase(b, b.ageGauge("botcore_runtime_oldest_ready_seconds",
		"How long the one of them that has waited longest has done so.", LabelRuntime))
	m.runtimeRunning = ofDatabase(b, b.gauge("botcore_runtime_turns_running", "{turn}",
		"Turns of the runtime that a runner has now.", LabelRuntime))
	m.tenantLimit = b.setGauge("botcore_tenant_turns_max", "{turn}",
		"Turns that have not ended that a tenant may have.")
	m.busy = b.counter("botcore_busy_total", "{call}",
		"Submits that were refused as busy, by the limit that was reached.", LabelLimit)

	m.stepAttempts = b.counter("botcore_step_attempts_total", "{attempt}",
		"Steps that a runner began to run, repeats included.", LabelRuntime, LabelEffect)
	m.steps = b.counter("botcore_steps_total", "{step}",
		"Steps that have an outcome, by what they were and what it was.", LabelRuntime, LabelKind, LabelEffect, LabelOutcome)

	m.claims = b.counter("botcore_lease_claims_total", "{claim}",
		"Threads that were claimed, for a runner or by botcore itself.", LabelOwner)
	m.renewals = b.counter("botcore_lease_renewals_total", "{lease}",
		"Leases that a heartbeat named, by what became of them.", LabelOutcome)
	m.refusedWrites = b.counter("botcore_lease_refused_writes_total", "{write}",
		"Writes that were refused because their lease was lost.")
	m.runnersDropped = b.counter("botcore_runners_dropped_total", "{runner}",
		"Runners whose stream this instance ended because they seemed to be gone.", LabelReason)
	m.runners = b.gauge("botcore_runners", "{runner}",
		"Runners that are connected.")
	m.slots = b.gauge("botcore_runner_slots", "{slot}",
		"Threads that the connected runners can have at once.")
	m.slotsInUse = b.gauge("botcore_runner_slots_in_use", "{slot}",
		"Threads that the connected runners have.")

	m.feedLag = b.seconds("botcore_feed_lag_seconds", short,
		"How long it took from the storing of an event until a live reader had it, once for each reader.")
	m.feedHeld = ofDatabase(b, b.ageGauge("botcore_feed_oldest_transaction_seconds",
		"The age of the oldest open transaction that may store events, and so holds later ones up."))
	m.feedReads = b.counter("botcore_feed_reads_total", "{read}",
		"Reads of the database for live readers, by whom they were for.", LabelKind)
	m.feedReaders = b.gauge("botcore_feed_readers", "{reader}",
		"Subscriptions, by whether they are live or still read the database on their own.", LabelState)
	m.feedBehind = b.counter("botcore_feed_readers_behind_total", "{reader}",
		"How often a live reader was too slow and had to go back to the database.")
	m.feedDropped = b.counter("botcore_feed_early_text_dropped_total", "{step}",
		"How often the early text of a step was dropped before readers had it.", LabelReason)
	m.generation = ofDatabase(b, b.gauge("botcore_store_generation", "{generation}",
		"The store generation, which is another number after each raise."))
	m.raises = b.counter("botcore_store_generation_raises_total", "{raise}",
		"How often this instance raised the store generation by itself, after a restore.")

	m.inboxRows = ofDatabase(b, b.gauge("botcore_inbox_rows", "{row}",
		"Submits that wait in the inbox."))
	m.inboxOldest = ofDatabase(b, b.ageGauge("botcore_inbox_oldest_seconds",
		"How long the oldest of them has waited."))
	m.inboxMoves = b.counter("botcore_inbox_moves_total", "{row}",
		"Submits that were decided, by where they came from and what they became.", LabelOrigin, LabelOutcome)
	m.inboxSkips = b.counter("botcore_inbox_locked_total", "{try}",
		"How often the submits of a thread were left for later because its thread was locked.")
	m.outboxRows = ofDatabase(b, b.gauge("botcore_outbox_rows", "{job}",
		"Jobs in the outbox that nobody has accepted yet, up to 100000."))
	m.outboxOldest = ofDatabase(b, b.ageGauge("botcore_outbox_oldest_seconds",
		"How long the oldest of them has been there."))
	m.outboxSends = b.counter("botcore_outbox_sends_total", "{job}",
		"Tries to send a job from the outbox, by how they went.", LabelOutcome)

	m.calls = b.counter("botcore_calls_total", "{call}",
		"Calls over the network that were let in, by whether they are streams.", LabelKind)
	m.outdated = b.gauge("botcore_schema_outdated", "{instance}",
		"1 if a newer botcore has migrated the database, so that this instance does nothing any more, and else 0.")

	m.busSent = b.counter("botcore_bus_sent_total", "{message}",
		"Messages sent to the other instances.")
	m.busReceived = b.counter("botcore_bus_received_total", "{message}",
		"Messages received from the other instances.")
	m.busReconnect = b.counter("botcore_bus_reconnects_total", "{connection}",
		"How often the instance heard the others again after it could not.")
	m.busFallback = b.counter("botcore_bus_fallbacks_total", "{fallback}",
		"How often the instance stopped hearing the others and began to poll.")
	m.busListening = b.gauge("botcore_bus_listening", "{instance}",
		"1 if the instance hears the others, and 0 if it polls.")
	m.busSentBytes = b.counter("botcore_bus_sent_bytes_total", "By",
		"Bytes of the messages sent to the other instances.")
	m.busReceivedBytes = b.counter("botcore_bus_received_bytes_total", "By",
		"Bytes of the messages received from the other instances.")
	m.busDropped = b.counter("botcore_bus_dropped_total", "{message}",
		"Messages on the bus that were not used, by why.", LabelReason)
	m.busConnected = b.gauge("botcore_bus_instances_connected", "{instance}",
		"Instances that this one hears on the bus, itself among them.")
	m.busAlive = b.gauge("botcore_bus_instances_alive", "{instance}",
		"Instances that the database lists as alive, this one among them.")

	m.transactions = b.seconds("botcore_db_transaction_seconds", short,
		"How long writes under a lease had their threads locked, until the end of the commit.")
	m.lockWaits = b.seconds("botcore_db_lock_wait_seconds", short,
		"How long writes under a lease waited before that, for a connection and for their threads.")
	m.unavailable = b.counter("botcore_unavailable_total", "{call}",
		"Calls that were told that botcore is unavailable, by why.", LabelCause)

	m.connections = b.gauge("botcore_db_connections", "{connection}",
		"Connections to the database that are open.", LabelPool, LabelState)
	m.connectionsMax = b.gauge("botcore_db_connections_max", "{connection}",
		"Connections to the database that there may be.", LabelPool)
	m.connectionWaits = b.observedCounter("botcore_db_connection_waits_total", "{wait}",
		"How often something had to wait for a connection, because none was free.", LabelPool)
	m.connectionWaitTime = b.observedSeconds("botcore_db_connection_wait_seconds_total",
		"How long that took, all of it together.", LabelPool)
}

// NewMetrics makes the instruments. It returns nil, which is off, without a
// provider. tenants says whether metrics have a tenant label, and ids what tenants and
// runtimes are called in labels.
func NewMetrics(p metric.MeterProvider, tenants bool, ids IDs) (*Metrics, error) {
	if p == nil {
		return nil, nil
	}
	m := &Metrics{meter: p.Meter(scope), tenants: tenants, ids: ids}
	b := &builder{meter: m.meter}
	m.build(b)
	return m, errors.Join(b.errs...)
}

// Instruments lists every metric.
func Instruments() []Instrument {
	b := &builder{meter: noop.Meter{}}
	new(Metrics).build(b)
	return b.all
}

// TurnSubmitted counts a turn that is in the queue now.
func (m *Metrics) TurnSubmitted(ctx context.Context, tenant, origin string) {
	if m == nil {
		return
	}
	m.turnsSubmitted.Add(ctx, 1, m.labels(tenant, attribute.String(LabelOrigin, origin)))
}

// TurnStarted counts a start.
func (m *Metrics) TurnStarted(ctx context.Context, tenant, runtime string) {
	if m == nil {
		return
	}
	m.turnsStarted.Add(ctx, 1, m.labels(tenant, m.runtime(runtime)))
}

// TurnQueued records how long a turn was in the queue, at its first start.
func (m *Metrics) TurnQueued(ctx context.Context, tenant, runtime string, waited time.Duration) {
	if m == nil {
		return
	}
	m.turnQueue.Record(ctx, waited.Seconds(), m.labels(tenant, m.runtime(runtime)))
}

// TurnEnded counts an end. status is one of model.TurnStatus.
func (m *Metrics) TurnEnded(ctx context.Context, tenant, runtime, status string) {
	if m == nil {
		return
	}
	m.turnsEnded.Add(ctx, 1, m.labels(tenant, m.runtime(runtime), attribute.String(LabelStatus, status)))
}

// Call counts a call that was let in. kind is CallUnary or CallStream.
func (m *Metrics) Call(ctx context.Context, kind string) {
	if m == nil {
		return
	}
	m.calls.Add(ctx, 1, metric.WithAttributes(attribute.String(LabelKind, kind)))
}

// ObserveSchema reads with each scrape whether the instance is older than the database's
// tables, until stop is called.
func (m *Metrics) ObserveSchema(outdated func() bool) (stop func(), err error) {
	if m == nil {
		return func() {}, nil
	}
	r, err := m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		is := int64(0)
		if outdated() {
			is = 1
		}
		o.ObserveInt64(m.outdated, is)
		return nil
	}, m.outdated)
	if err != nil {
		return nil, err
	}
	return func() { _ = r.Unregister() }, nil
}

// Pool is what a pool of connections to the database looks like now.
type Pool struct {
	Name             string // "main" on Postgres, and "read" and "write" on SQLite
	InUse, Idle, Max int64
	// Waits is how often something had to wait since the start, and Waited for how
	// long in all.
	Waits  int64
	Waited time.Duration
}

// ObservePools reads the pools with each scrape, until stop is called. read must
// not wait for anything.
func (m *Metrics) ObservePools(read func() []Pool) (stop func(), err error) {
	if m == nil {
		return func() {}, nil
	}
	r, err := m.meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, p := range read() {
			pool := attribute.String(LabelPool, p.Name)
			o.ObserveInt64(m.connections, p.InUse, metric.WithAttributes(pool, attribute.String(LabelState, "in_use")))
			o.ObserveInt64(m.connections, p.Idle, metric.WithAttributes(pool, attribute.String(LabelState, "idle")))
			o.ObserveInt64(m.connectionsMax, p.Max, metric.WithAttributes(pool))
			o.ObserveInt64(m.connectionWaits, p.Waits, metric.WithAttributes(pool))
			o.ObserveFloat64(m.connectionWaitTime, p.Waited.Seconds(), metric.WithAttributes(pool))
		}
		return nil
	}, m.connections, m.connectionsMax, m.connectionWaits, m.connectionWaitTime)
	if err != nil {
		return nil, err
	}
	return func() { _ = r.Unregister() }, nil
}

// labels adds the tenant to the others, if there are tenant labels.
func (m *Metrics) labels(tenant string, others ...attribute.KeyValue) metric.MeasurementOption {
	if m.tenants {
		others = append(others, m.tenant(tenant))
	}
	return metric.WithAttributes(others...)
}

// labelsOf is labels for a tenant's identifier.
func (m *Metrics) labelsOf(id string, others ...attribute.KeyValue) metric.MeasurementOption {
	if m.tenants {
		others = append(others, tenantID(id))
	}
	return metric.WithAttributes(others...)
}

// builder makes instruments and notes what it made.
type builder struct {
	meter metric.Meter
	all   []Instrument
	errs  []error
}

func (b *builder) note(name string, k Kind, unit, help string, labels []string, err error) {
	b.all = append(b.all, Instrument{Name: name, Kind: k, Unit: unit, Help: help, Labels: labels})
	if err != nil {
		b.errs = append(b.errs, err)
	}
}

func (b *builder) counter(name, unit, help string, labels ...string) metric.Int64Counter {
	i, err := b.meter.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(help))
	b.note(name, Counter, unit, help, labels, err)
	return i
}

func (b *builder) seconds(name string, buckets []float64, help string, labels ...string) metric.Float64Histogram {
	i, err := b.meter.Float64Histogram(name, metric.WithUnit("s"), metric.WithDescription(help), metric.WithExplicitBucketBoundaries(buckets...))
	b.note(name, Histogram, "s", help, labels, err)
	return i
}

func (b *builder) gauge(name, unit, help string, labels ...string) metric.Int64ObservableGauge {
	i, err := b.meter.Int64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(help))
	b.note(name, Gauge, unit, help, labels, err)
	return i
}

func (b *builder) setGauge(name, unit, help string, labels ...string) metric.Int64Gauge {
	i, err := b.meter.Int64Gauge(name, metric.WithUnit(unit), metric.WithDescription(help))
	b.note(name, Gauge, unit, help, labels, err)
	return i
}

func (b *builder) ageGauge(name, help string, labels ...string) metric.Float64ObservableGauge {
	i, err := b.meter.Float64ObservableGauge(name, metric.WithUnit("s"), metric.WithDescription(help))
	b.note(name, Gauge, "s", help, labels, err)
	return i
}

// ofDatabase marks the metric that was noted last, which i is.
func ofDatabase[T any](b *builder, i T) T {
	b.all[len(b.all)-1].Database = true
	return i
}

func (b *builder) observedCounter(name, unit, help string, labels ...string) metric.Int64ObservableCounter {
	i, err := b.meter.Int64ObservableCounter(name, metric.WithUnit(unit), metric.WithDescription(help))
	b.note(name, Counter, unit, help, labels, err)
	return i
}

func (b *builder) observedSeconds(name, help string, labels ...string) metric.Float64ObservableCounter {
	i, err := b.meter.Float64ObservableCounter(name, metric.WithUnit("s"), metric.WithDescription(help))
	b.note(name, Counter, "s", help, labels, err)
	return i
}
