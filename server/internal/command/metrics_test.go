package command

import (
	"context"
	"errors"
	"fmt"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus/bustest"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/inbox"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// metricsRig is an instance that runs and is measured.
type metricsRig struct {
	*accessRig
	c      *Commands
	reader *sdkmetric.ManualReader
	id     Identity

	mu    sync.Mutex
	moved map[string]bool // what until has seen above 0
}

// The names that clients and runners use in these tests. None may be in a metric.
const (
	markTenant  = "marker-tenant"
	markRuntime = "marker-runtime"
	markNobody  = "marker-nobody"
)

func newMetricsRig(t *testing.T, db *dbtest.DB, change func(*config.Config, *AppOptions)) *metricsRig {
	t.Helper()
	cfg, _, err := config.Resolve(nil, func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": db.URL, "BOTCORE_TOKEN": testToken, "BOTCORE_SWEEP_INTERVAL": "50ms", "BOTCORE_LEASE_TTL": "30s"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := sdkmetric.NewManualReader()
	log := slog.New(slog.DiscardHandler)
	o := AppOptions{Logger: log, MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), MetricsInterval: 10 * time.Millisecond}
	if change != nil {
		change(&cfg, &o)
	}
	app, err := OpenApp(t.Context(), cfg, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	r := &metricsRig{accessRig: &accessRig{T: t, app: app, db: db, st: app.db.Store, tok: &Tokens{st: app.db.Store, log: log}},
		c: app.Commands, reader: reader, moved: map[string]bool{}}
	r.id = r.identify(testToken)
	r.run()
	return r
}

// collect has the value of each series, and of a histogram how much it has.
func (r *metricsRig) collect() map[string]float64 {
	r.Helper()
	var got metricdata.ResourceMetrics
	if err := r.reader.Collect(context.Background(), &got); err != nil {
		r.Fatal(err)
	}
	out := map[string]float64{}
	for _, s := range got.ScopeMetrics {
		for _, m := range s.Metrics {
			add := func(set attribute.Set, v float64) { out[m.Name+" "+set.Encoded(attribute.DefaultEncoder())] = v }
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					add(p.Attributes, float64(p.Value))
				}
			case metricdata.Sum[float64]:
				for _, p := range d.DataPoints {
					add(p.Attributes, p.Value)
				}
			case metricdata.Gauge[int64]:
				for _, p := range d.DataPoints {
					add(p.Attributes, float64(p.Value))
				}
			case metricdata.Gauge[float64]:
				for _, p := range d.DataPoints {
					add(p.Attributes, p.Value)
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					add(p.Attributes, float64(p.Count))
					if p.Sum < 0 || p.Sum > 600*float64(p.Count) {
						r.Errorf("%s has %v seconds in %d measurements", m.Name, p.Sum, p.Count)
					}
				}
			default:
				r.Fatalf("this test doesn't know %T", m.Data)
			}
		}
	}
	return out
}

// sum adds up the series of a metric whose labels have all of these.
func sum(all map[string]float64, name string, labels ...string) (n float64, found bool) {
	for series, v := range all {
		of, set, _ := strings.Cut(series, " ")
		if of == name && !slices.ContainsFunc(labels, func(l string) bool { return !slices.Contains(strings.Split(set, ","), l) }) {
			n, found = n+v, true
		}
	}
	return n, found
}

// until waits for a metric to be as it must.
func (r *metricsRig) until(name string, ok func(n float64) bool, labels ...string) {
	r.Helper()
	var all map[string]float64
	done := false
	defer func() {
		if !done {
			r.Logf("there is %v", slices.Sorted(maps.Keys(all)))
		}
	}()
	await.Until(r, fmt.Sprintf("%s %v to be as it must be", name, labels), func() bool {
		all = r.collect()
		n, found := sum(all, name, labels...)
		if done = found && ok(n); done {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.moved[name] = r.moved[name] || n > 0
		}
		return done
	})
}

func is(want float64) func(float64) bool { return func(n float64) bool { return n == want } }
func some(n float64) bool                { return n > 0 }

func (r *metricsRig) tenant() string  { return "tenant_id=" + r.ids().Tenant(markTenant) }
func (r *metricsRig) runtime() string { return "runtime_id=" + r.ids().Runtime(markRuntime) }

func (r *metricsRig) ids() *model.NameIDs {
	r.Helper()
	key, err := r.st.PageKey(context.Background())
	if err != nil {
		r.Fatal(err)
	}
	return model.NewNameIDs(key)
}

// namesAreThere checks that every identifier in the metrics leads to its name.
func (r *metricsRig) namesAreThere() {
	r.Helper()
	labels := regexp.MustCompile(`(tenant|runtime)_id=([^,]*)`)
	for series := range r.collect() {
		for _, l := range labels.FindAllStringSubmatch(series, -1) {
			if l[2] == telemetry.Other {
				continue
			}
			list, want := r.c.ListTenants, r.ids().Tenant
			if l[1] == "runtime" {
				list, want = r.c.ListRuntimes, r.ids().Runtime
			}
			got, e := list(context.Background(), Local(), []string{l[2]}, 0, "")
			if e != nil || len(got.Names) != 1 || got.Names[0].ID != l[2] || want(got.Names[0].Name) != l[2] {
				r.Errorf("the name behind %s in %s is %+v, %v", l[0], series, got, e)
			}
		}
	}
}

// begin has a runner accept a new turn.
func (r *metricsRig) begin(in mail) *model.Assignment {
	r.Helper()
	r.submit(r.thread(markRuntime, markTenant))
	return r.accept(r.id, r.offered(in))
}

func (r *metricsRig) offered(in mail) *model.Offer {
	r.Helper()
	for {
		if w := r.got(in); w.Offer != nil {
			return w.Offer
		}
	}
}

func (r *metricsRig) step(a *model.Assignment, key string, effect model.Effect) model.Outcome {
	r.Helper()
	out, e := r.c.BeginStep(r.Context(), r.id, a.Lease, a.Turn.ID, key, model.StepSpec{Effect: effect})
	r.no(e)
	return out
}

func (r *metricsRig) commit(a *model.Assignment, key string, sc StepCommit) {
	r.Helper()
	_, e := r.c.CommitStep(r.Context(), r.id, a.Lease, a.Turn.ID, key, sc)
	r.no(e)
}

func (r *metricsRig) end(a *model.Assignment) *model.Offer {
	r.Helper()
	next, e := r.c.EndTurn(r.Context(), r.id, a.Lease, a.Turn.ID, TurnEnd{Status: model.TurnDone})
	r.no(e)
	return next
}

func (r *metricsRig) no(e *Error) {
	r.Helper()
	if e != nil {
		r.Fatal(e)
	}
}

// slowSink takes one event, and then nothing until it is let go.
type slowSink struct {
	noSink
	live, stuck, free chan struct{}
	once              *sync.Once
}

func newSlowSink() slowSink {
	return slowSink{noSink{started: make(chan struct{}, 1)}, make(chan struct{}, 100), make(chan struct{}), make(chan struct{}), new(sync.Once)}
}

func (s slowSink) Event(model.Event, model.Cursor) error {
	s.once.Do(func() { close(s.stuck) })
	<-s.free
	return nil
}

func (s slowSink) Checkpoint(_ model.Cursor, live bool) error {
	if live {
		select {
		case s.live <- struct{}{}:
		default:
		}
	}
	return nil
}

// flakyMail refuses the first jobs that it is sent, and holds the others until it may
// take them.
type flakyMail struct {
	refused *sync.Once
	take    chan struct{}
}

func (flakyMail) Info() driver.BridgeInfo                             { return driver.BridgeInfo{Name: "flaky"} }
func (flakyMail) Receive(context.Context, string, driver.OnJob) error { return nil }
func (m flakyMail) Send(ctx context.Context, _ string, _ driver.Job) (err error) {
	m.refused.Do(func() { err = errors.New("not now") })
	if err != nil {
		return err
	}
	select {
	case <-m.take:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// event is something that happens, and the metrics that must show it.
type event struct {
	what string
	// postgres says that it can only happen there.
	postgres bool
	moves    []string
	change   func(*config.Config, *AppOptions)
	happens  func(*metricsRig)
}

func onPostgresBus(c *config.Config, _ *AppOptions) { c.Bus = "postgres" }

// onHub puts an instance on a bus in memory.
func onHub(hub *bustest.Hub) func(*config.Config, *AppOptions) {
	return func(c *config.Config, o *AppOptions) { c.Bus, o.carrier = "nats", hub.Join() }
}

// events are what the metrics are about. Each has a database of its own.
func events() []event {
	hub := &bustest.Hub{}
	return []event{
		{what: "a turn", moves: []string{"botcore_turns_submitted_total", "botcore_turns_started_total", "botcore_turns_ended_total",
			"botcore_turn_queue_seconds", "botcore_turn_run_seconds", "botcore_step_attempts_total", "botcore_steps_total",
			"botcore_lease_claims_total", "botcore_lease_renewals_total", "botcore_lease_refused_writes_total", "botcore_db_transaction_seconds",
			"botcore_db_lock_wait_seconds", "botcore_inbox_moves_total", "botcore_runners", "botcore_runner_slots", "botcore_runner_slots_in_use",
			"botcore_runtime_turns_running"},
			happens: func(r *metricsRig) {
				work, _ := r.work(r.id, "w", 3, markRuntime)
				r.until("botcore_runners", is(1))
				r.until("botcore_runner_slots", is(3))
				a := r.begin(work)
				r.until("botcore_runner_slots_in_use", is(1))
				r.until("botcore_runtime_turns_running", is(1), r.runtime())
				r.step(a, "good", model.EffectPure)
				r.commit(a, "good", StepCommit{Value: []byte("1")})
				r.step(a, "bad", model.EffectIdempotent)
				why := "it broke"
				r.commit(a, "bad", StepCommit{Failure: &why})
				gone := a.Lease
				gone.Epoch++
				if _, e := r.c.Heartbeat(r.Context(), r.id, "w", []model.Lease{a.Lease, gone}); e != nil {
					r.Fatal(e)
				}
				if _, e := r.c.SaveRefs(r.Context(), r.id, gone, nil, false, ""); e == nil || e.Code != CodeLeaseLost {
					r.Errorf("a write with an old lease: %v", e)
				}
				r.end(a)
				t, rt := r.tenant(), r.runtime()
				r.until("botcore_turns_submitted_total", is(1), t, "origin=api")
				r.until("botcore_turns_started_total", is(1), t, rt)
				r.until("botcore_turns_ended_total", is(1), t, rt, "status=done")
				r.until("botcore_turn_queue_seconds", is(1), t, rt)
				r.until("botcore_turn_run_seconds", is(1), t, rt)
				r.until("botcore_step_attempts_total", is(1), rt, "effect=pure")
				r.until("botcore_step_attempts_total", is(1), rt, "effect=idempotent")
				r.until("botcore_steps_total", is(1), rt, "kind=step", "effect=pure", "outcome=done")
				r.until("botcore_steps_total", is(1), rt, "kind=step", "effect=idempotent", "outcome=failed")
				r.until("botcore_lease_claims_total", is(1), "owner=runner")
				r.until("botcore_lease_renewals_total", is(1), "outcome=renewed")
				r.until("botcore_lease_renewals_total", is(1), "outcome=lost")
				r.until("botcore_lease_refused_writes_total", is(1))
				r.until("botcore_db_transaction_seconds", some)
				r.until("botcore_db_lock_wait_seconds", some)
				r.until("botcore_inbox_moves_total", is(1), "origin=api", "outcome=queued")
			}},
		{what: "a turn that nobody takes", moves: []string{"botcore_turns_unfinished", "botcore_turn_oldest_ready_seconds", "botcore_tenant_turns_max", "botcore_store_generation"},
			happens: func(r *metricsRig) {
				thread := r.thread(markNobody, markTenant)
				r.submit(thread)
				r.submit(thread)
				r.until("botcore_turns_unfinished", is(2), r.tenant(), "status=queued")
				r.until("botcore_turn_oldest_ready_seconds", some, r.tenant())
				r.until("botcore_tenant_turns_max", is(float64(r.c.o.MaxTenant)))
				r.until("botcore_store_generation", some)
				before, _ := sum(r.collect(), "botcore_store_generation")
				if _, err := r.st.RaiseGeneration(r.Context()); err != nil {
					r.Fatal(err)
				}
				r.until("botcore_store_generation", func(n float64) bool { return n > before })
				// Anybody can make up a runtime, so that one has no name.
				if e := r.c.Cancel(r.Context(), r.id, model.CancelTarget{Thread: thread}); e != nil {
					r.Fatal(e)
				}
				r.until("botcore_turns_ended_total", is(2), r.tenant(), "runtime_id=other", "status=cancelled")
				r.until("botcore_lease_claims_total", some, "owner=engine")
				if n, found := sum(r.collect(), "botcore_turn_run_seconds"); found {
					r.Errorf("%v turns that never started have run", n)
				}
			}},
		{what: "turns that wait for a runtime", moves: []string{"botcore_runtime_turns_ready", "botcore_runtime_oldest_ready_seconds"},
			happens: func(r *metricsRig) {
				if _, _, e := r.tok.Create(r.Context(), r.id, NewToken{Kind: "runner", Name: "pool", Runtimes: []string{markRuntime}, Tenants: []string{markTenant}}); e != nil {
					r.Fatal(e)
				}
				// A pool without a runner has its series, so that it can grow from nothing.
				r.until("botcore_runtime_turns_ready", is(0), r.runtime())
				r.until("botcore_runtime_oldest_ready_seconds", is(0), r.runtime())
				r.submit(r.thread(markRuntime, markTenant))
				r.submit(r.thread(markRuntime, markTenant))
				r.submit(r.thread(markNobody, markTenant))
				r.until("botcore_runtime_turns_ready", is(2), r.runtime())
				r.until("botcore_runtime_oldest_ready_seconds", some, r.runtime())
				r.until("botcore_runtime_turns_ready", is(1), "runtime_id=other")
			}},
		{what: "calls", moves: []string{"botcore_calls_total"},
			happens: func(r *metricsRig) {
				r.app.Access.Called(r.Context(), false)
				r.app.Access.Called(r.Context(), true)
				r.until("botcore_calls_total", is(1), "kind=unary")
				r.until("botcore_calls_total", is(1), "kind=stream")
			}},
		{what: "a newer botcore that migrates the database", moves: []string{"botcore_schema_outdated"},
			happens: func(r *metricsRig) {
				r.until("botcore_schema_outdated", is(0))
				r.app.Retire()
				r.until("botcore_schema_outdated", is(1))
			}},
		{what: "a runner that is gone", moves: []string{"botcore_turns_lost_total", "botcore_runners_dropped_total"},
			change: func(c *config.Config, _ *AppOptions) { c.LeaseTTL = time.Second },
			happens: func(r *metricsRig) {
				first, _ := r.work(r.id, "first", 1, markRuntime)
				a := r.begin(first)
				r.step(a, "once", model.EffectOnce)
				r.step(a, "again", model.EffectPure)
				second, _ := r.work(r.id, "second", 1, markRuntime)
				b := r.accept(r.id, r.offered(second))
				if out := r.step(b, "once", model.EffectOnce); !out.Unknown {
					r.Errorf("the step came to %+v", out)
				}
				r.step(b, "again", model.EffectPure)
				r.until("botcore_step_attempts_total", is(2), r.runtime(), "effect=pure")
				r.until("botcore_runners_dropped_total", is(1), "reason=lease")
				r.until("botcore_turns_lost_total", is(1), r.tenant(), r.runtime(), "outcome=taken_over")
				r.until("botcore_steps_total", is(1), r.runtime(), "effect=once", "outcome=unknown")
				r.until("botcore_turns_started_total", is(2))
				r.until("botcore_turn_queue_seconds", is(1)) // only the first start
			}},
		{what: "a reader that is too slow", moves: []string{"botcore_feed_lag_seconds", "botcore_feed_reads_total", "botcore_feed_readers",
			"botcore_feed_readers_behind_total", "botcore_feed_early_text_dropped_total"},
			happens: func(r *metricsRig) {
				ctx, cancel := context.WithCancel(r.Context())
				defer cancel()
				in, done := newSlowSink(), make(chan struct{})
				go func() {
					defer close(done)
					r.c.Subscribe(ctx, r.id, model.Selector{Under: model.Scope{markTenant}}, SubscribeFrom{}, in)
				}()
				<-in.live
				r.until("botcore_feed_readers", is(1), "state=live")
				r.until("botcore_feed_readers", is(0), "state=behind")
				work, _ := r.work(r.id, "w", 1, markRuntime)
				a := r.begin(work)
				<-in.stuck
				r.step(a, "talk", model.EffectPure)
				if _, e := r.c.StreamText(ctx, r.id, a.Lease, a.Turn.ID, "talk", 0, "hello", true); e != nil {
					r.Fatal(e)
				}
				// More than may wait for one reader.
				for i := range 3 {
					key := fmt.Sprint("much ", i)
					r.step(a, key, model.EffectPure)
					var many []model.NewEvent
					for range 500 {
						many = append(many, model.NewEvent{Type: "message", Data: []byte("1")})
					}
					r.commit(a, key, StepCommit{Value: []byte("1"), Events: many})
				}
				time.Sleep(500 * time.Millisecond) // the feed has read them by then
				close(in.free)
				r.until("botcore_feed_readers_behind_total", some)
				r.until("botcore_feed_early_text_dropped_total", is(1), "reason=reader")
				r.until("botcore_feed_lag_seconds", some)
				r.until("botcore_feed_reads_total", some, "kind=shared")
				r.until("botcore_feed_reads_total", some, "kind=single")
				cancel()
				<-done
				r.until("botcore_feed_readers", is(0), "state=live")
			}},
		{what: "a restore", moves: []string{"botcore_store_generation_raises_total"},
			happens: func(r *metricsRig) {
				if _, tracked, err := r.st.History(r.Context()); err != nil || !tracked {
					r.Skipf("this database can't tell one history from another (%v)", err)
				}
				if r.db.Pool() != nil {
					r.db.Exec(r, `UPDATE feed SET database = 0`)
				} else {
					r.db.Exec(r, `UPDATE feed SET file = 'another'`)
				}
				ctx, cancel := context.WithCancel(r.Context())
				defer cancel()
				go r.c.Subscribe(ctx, r.id, model.Selector{Under: model.Scope{markTenant}}, SubscribeFrom{}, noSink{})
				r.until("botcore_store_generation_raises_total", is(1))
			}},
		{what: "submits of apps", moves: []string{"botcore_inbox_rows", "botcore_inbox_oldest_seconds"},
			happens: func(r *metricsRig) {
				thread := r.thread(markNobody, markTenant)
				// Again until somebody has looked before all were moved. Between two rounds
				// nothing is submitted: on SQLite, that would keep the mover from writing.
				rows, oldest, sent := false, false, 0
				for began := time.Now(); !rows || !oldest; {
					if time.Since(began) > time.Minute {
						r.Fatal("nobody has seen the inbox with something in it")
					}
					if err := r.db.InTx(r.Context(), func(tx driver.Tx) error {
						for range 100 {
							if _, e := r.c.SubmitIn(r.Context(), r.id, tx, thread, hi, "", model.SubmitQueue); e != nil {
								return e
							}
						}
						return nil
					}); err != nil {
						r.Fatal(err)
					}
					sent += 100
					r.until("botcore_inbox_moves_total", func(moved float64) bool {
						all := r.collect()
						n, _ := sum(all, "botcore_inbox_rows")
						age, _ := sum(all, "botcore_inbox_oldest_seconds")
						rows, oldest = rows || n > 0, oldest || age > 0
						return moved == float64(sent)
					}, "origin=app", "outcome=queued")
				}
				r.moved["botcore_inbox_rows"], r.moved["botcore_inbox_oldest_seconds"] = rows, oldest
				r.until("botcore_turns_submitted_total", is(float64(sent)), r.tenant(), "origin=app")
			},
			change: func(c *config.Config, _ *AppOptions) { c.MaxQueued, c.MaxTenantTurns = 100000, 100000 }},
		{what: "a thread that is locked", postgres: true, moves: []string{"botcore_inbox_locked_total", "botcore_inbox_oldest_seconds"},
			happens: func(r *metricsRig) {
				thread := r.thread(markNobody, markTenant)
				sent := make(chan *Error, 1)
				if err := r.db.InTx(r.Context(), func(tx driver.Tx) error {
					if err := dbtest.ExecTx(r.Context(), tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, thread); err != nil {
						return err
					}
					go func() {
						_, e := r.c.Submit(r.Context(), r.id, thread, hi, "", model.SubmitQueue)
						sent <- e
					}()
					r.until("botcore_inbox_locked_total", some)
					r.until("botcore_inbox_rows", is(1))
					r.until("botcore_inbox_oldest_seconds", some)
					return nil
				}); err != nil {
					r.Fatal(err)
				}
				r.no(<-sent)
				r.until("botcore_inbox_rows", is(0))
			}},
		mailed(),
		{what: "too much for a thread or a tenant", moves: []string{"botcore_busy_total"},
			change: func(c *config.Config, _ *AppOptions) { c.MaxQueued, c.MaxTenantTurns = 1, 2 },
			happens: func(r *metricsRig) {
				a, b, c := r.thread(markNobody, markTenant), r.thread(markNobody, markTenant), r.thread(markNobody, markTenant)
				r.submit(a)
				busy := func(thread string) {
					_, e := r.c.Submit(r.Context(), r.id, thread, hi, "", model.SubmitQueue)
					code(r.T, "one more", e, CodeBusy)
				}
				busy(a)
				r.submit(b)
				busy(c)
				r.until("botcore_busy_total", is(1), "limit=thread")
				r.until("botcore_busy_total", is(1), "limit=tenant")
			}},
		{what: "a call that is cut short", moves: []string{"botcore_unavailable_total"},
			happens: func(r *metricsRig) {
				ctx, cancel := context.WithCancel(r.Context())
				cancel()
				_, e := r.c.CreateThread(ctx, r.id, []string{markTenant}, nil, markRuntime, "")
				code(r.T, "a call that is over", e, CodeUnavailable)
				r.until("botcore_unavailable_total", is(1), "cause=cut_short")
			}},
		{what: "a store without a neighbour", moves: []string{"botcore_bus_listening"},
			happens: func(r *metricsRig) { r.until("botcore_bus_listening", is(1)) }},
		{what: "two instances", postgres: true, moves: []string{"botcore_bus_sent_total", "botcore_bus_received_total", "botcore_bus_reconnects_total", "botcore_bus_fallbacks_total"},
			change: onPostgresBus,
			happens: func(r *metricsRig) {
				other := newMetricsRig(r.T, r.db, onPostgresBus)
				other.moved = r.moved
				r.until("botcore_bus_listening", is(1))
				other.until("botcore_bus_listening", is(1))
				r.submit(r.thread(markNobody, markTenant))
				r.until("botcore_bus_sent_total", some)
				other.until("botcore_bus_received_total", some)
				r.db.Exec(r, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
					WHERE application_name LIKE 'botcore\_' || md5(current_schema()) || '/%'`)
				r.until("botcore_bus_fallbacks_total", some)
				r.until("botcore_bus_reconnects_total", some)
				// Both call the same tenant the same, and count its turns once each.
				r.until("botcore_turns_unfinished", is(1), r.tenant())
				other.until("botcore_turns_unfinished", is(1), r.tenant())
			}},
		{what: "two instances that pass messages on", postgres: true, moves: []string{"botcore_bus_sent_bytes_total", "botcore_bus_received_bytes_total",
			"botcore_bus_dropped_total", "botcore_bus_instances_connected", "botcore_bus_instances_alive"},
			change: onHub(hub),
			happens: func(r *metricsRig) {
				other := newMetricsRig(r.T, r.db, onHub(hub))
				other.moved = r.moved
				for _, i := range []*metricsRig{r, other} {
					i.until("botcore_bus_instances_connected", is(2))
					i.until("botcore_bus_instances_alive", is(2))
				}
				r.submit(r.thread(markNobody, markTenant))
				r.until("botcore_bus_sent_bytes_total", some)
				other.until("botcore_bus_received_bytes_total", some)
				// Somebody on the bus who doesn't have the key of the installation.
				hub.Inject(bustest.Message{Data: []byte("a message of " + markTenant)})
				hub.Inject(bustest.Message{Data: nil})
				r.until("botcore_bus_dropped_total", some, "reason=stranger")
			}},
		{what: "a write that takes long", postgres: true, moves: []string{"botcore_feed_oldest_transaction_seconds"},
			happens: func(r *metricsRig) {
				l, _ := r.heldBy(r.id, "w")
				l.Owner = r.id.owner("w")
				if err := r.st.Fenced(r.Context(), l, func(store.Fenced) error {
					r.until("botcore_feed_oldest_transaction_seconds", some)
					return nil
				}); err != nil {
					r.Fatal(err)
				}
				r.until("botcore_feed_oldest_transaction_seconds", is(0))
			}},
		{what: "many calls at once", moves: []string{"botcore_db_connections", "botcore_db_connections_max", "botcore_db_connection_waits_total", "botcore_db_connection_wait_seconds_total"},
			change: func(c *config.Config, _ *AppOptions) {
				if strings.HasPrefix(c.DatabaseURL, "postgres") {
					c.DatabaseURL += "&pool_max_conns=4"
				}
			},
			happens: func(r *metricsRig) {
				r.until("botcore_db_connections_max", some)
				var wg sync.WaitGroup
				for range 20 {
					wg.Go(func() {
						for range 10 {
							r.c.CreateThread(r.Context(), r.id, []string{markTenant}, nil, markNobody, "")
						}
					})
				}
				wg.Wait()
				r.until("botcore_db_connections", some)
				r.until("botcore_db_connection_waits_total", some)
				r.until("botcore_db_connection_wait_seconds_total", some)
			}},
	}
}

func mailed() event {
	m := flakyMail{new(sync.Once), make(chan struct{})}
	return event{what: "jobs for an app", moves: []string{"botcore_outbox_rows", "botcore_outbox_oldest_seconds", "botcore_outbox_sends_total"},
		change: func(_ *config.Config, o *AppOptions) {
			o.Bridges = []BridgeOptions{{Bridge: m, Send: []string{"mail"}}}
		},
		happens: func(r *metricsRig) {
			work, _ := r.work(r.id, "w", 1, markRuntime)
			a := r.begin(work)
			r.step(a, "k", model.EffectPure)
			r.commit(a, "k", StepCommit{Value: []byte("1"), Outbox: []model.OutboxJob{{Queue: "mail"}, {Queue: "nobodys"}}})
			r.until("botcore_outbox_rows", is(2))
			r.until("botcore_outbox_oldest_seconds", some)
			r.until("botcore_outbox_sends_total", is(1), "outcome=failed")
			close(m.take)
			r.until("botcore_outbox_sends_total", is(1), "outcome=accepted")
			r.until("botcore_outbox_rows", is(1))
		}}
}

// Every metric that is documented moves when what it is about happens, on both
// databases, and says nothing of who it happened to.
func TestEveryMetricMoves(t *testing.T) {
	for name, open := range map[string]func(testing.TB) *dbtest.DB{"SQLite": dbtest.SQLite, "Postgres": dbtest.Postgres} {
		for _, e := range events() {
			t.Run(name+"/"+e.what, func(t *testing.T) {
				if e.postgres && name != "Postgres" {
					t.Skip("this can't happen on SQLite")
				}
				t.Parallel()
				db := open(t)
				if err := db.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				r := newMetricsRig(t, db, e.change)
				e.happens(r)
				for _, m := range e.moves {
					if !r.moved[m] {
						t.Errorf("nothing shows that %s has moved", m)
					}
				}
				for series := range r.collect() {
					if strings.Contains(series, "marker") {
						t.Errorf("a metric has a name that somebody chose: %s", series)
					}
				}
				r.namesAreThere()
			})
		}
	}
	moved := map[string]bool{}
	for _, e := range events() {
		for _, m := range e.moves {
			moved[m] = true
		}
	}
	for _, i := range telemetry.Instruments() {
		if !moved[i.Name] {
			t.Errorf("no event here moves %s; add one that does", i.Name)
		}
		delete(moved, i.Name)
	}
	for m := range moved {
		t.Errorf("there is no metric %s", m)
	}
}

// Each turn that gets into a queue is counted, whoever put it there.
func TestTurnsAreCountedWhereverTheyComeFrom(t *testing.T) {
	r := newMetricsRig(t, dbtest.Open(t), nil)
	work, _ := r.work(r.id, "w", 2, markRuntime)
	thread := r.thread(markRuntime, markTenant)
	r.submit(thread)
	steers := model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true, Steer: true}} // and can't park
	begin := func(o *model.Offer) *model.Assignment {
		t.Helper()
		a, _, e := r.c.AcceptTurn(t.Context(), r.id, o.Lease, o.Turn, steers)
		r.no(e)
		return a
	}
	a := begin(r.offered(work))
	out, e := r.c.BeginStep(t.Context(), r.id, a.Lease, a.Turn.ID, "child", model.StepSpec{Spawn: &model.Spawn{Runtime: markRuntime, Input: hi}})
	spawned(t, out, e)
	child := begin(r.offered(work))
	r.end(child)
	r.until("botcore_turns_submitted_total", is(1), r.tenant(), "origin=result")

	// Input that the turn doesn't take before it ends becomes a turn of its own.
	sent, e := r.c.Submit(t.Context(), r.id, thread, hi, "", model.SubmitSteer)
	r.no(e)
	if !sent.Steered {
		t.Fatal("the input doesn't steer")
	}
	r.end(a)
	r.until("botcore_turns_submitted_total", is(1), r.tenant(), "origin=steer")
	r.until("botcore_turns_submitted_total", is(1), r.tenant(), "origin=api")
	r.until("botcore_turns_submitted_total", is(1), r.tenant(), "origin=child")
	r.until("botcore_inbox_moves_total", is(1), "origin=api", "outcome=steered")
}

// Without tenant labels, however many tenants there are, each metric has one series
// for all of them. And however many runtimes clients make up, none is a label.
func TestManyTenants(t *testing.T) {
	r := newMetricsRig(t, dbtest.Open(t), func(c *config.Config, _ *AppOptions) { c.NoTenantLabels = true })
	const tenants = 300
	for i := range tenants {
		r.submit(r.thread(fmt.Sprint("made-up-", i), fmt.Sprint(markTenant, i)))
	}
	r.until("botcore_turns_unfinished", is(tenants))
	r.until("botcore_turns_submitted_total", is(tenants))
	count := map[string]int{}
	for series := range r.collect() {
		name, _, _ := strings.Cut(series, " ")
		if count[name]++; count[name] > 4 || strings.Contains(series, "tenant_id") || strings.Contains(series, "made-up") {
			t.Errorf("there is %s", series)
		}
	}
}

// Whoever can't read the key gets no metrics or spans that name nobody, but an error.
func TestMetricsNeedTheKey(t *testing.T) {
	db := dbtest.Open(t)
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	o := AppOptions{MeterProvider: sdkmetric.NewMeterProvider(), Logger: slog.New(slog.DiscardHandler)}
	if _, err := NewApp(keyless{db.Store}, cfg, o); !errors.Is(err, errInstallationKey) {
		t.Errorf("with metrics: %v", err)
	}
	o.MeterProvider, o.TracerProvider = nil, sdktrace.NewTracerProvider()
	if _, err := NewApp(keyless{db.Store}, cfg, o); !errors.Is(err, errInstallationKey) {
		t.Errorf("with traces: %v", err)
	}
	o.TracerProvider = nil
	if _, err := NewApp(keyless{db.Store}, cfg, o); err != nil {
		t.Errorf("without metrics: %v", err)
	}
}

type keyless struct{ store.Store }

func (keyless) PageKey(context.Context) ([]byte, error) { return nil, model.ErrUnavailable }

// Every way to be unavailable has a cause of its own.
func TestCauses(t *testing.T) {
	seen := map[string]bool{}
	log := slog.New(slog.DiscardHandler)
	for _, err := range []error{store.ErrNoWriteLock, inbox.ErrNotInTime, inbox.ErrStopping, inbox.ErrUnknown, store.ErrNoConnection,
		store.ErrThreadsLocked, model.ErrUnavailable, context.Canceled} {
		if e := errorFrom(t.Context(), log, "op", err); e.Code != CodeUnavailable || seen[causeOf(err)] {
			t.Errorf("%v is %s because of %s", err, e.Code.Label(), causeOf(err))
		}
		seen[causeOf(err)] = true
	}
}

// A turn that lost its runner and can't go on is counted as what it became.
func TestLostTurnsThatEnd(t *testing.T) {
	t.Parallel()
	r := newMetricsRig(t, dbtest.Open(t), func(c *config.Config, _ *AppOptions) { c.LeaseTTL = time.Second })
	work, _ := r.work(r.id, "w", 2, markRuntime)
	a := r.begin(work)
	r.submit(r.thread(markRuntime, markTenant))
	o := r.offered(work)
	if _, _, e := r.c.AcceptTurn(t.Context(), r.id, o.Lease, o.Turn, model.RuntimeInfo{Version: "v1"}); e != nil { // it can't replay
		t.Fatal(e)
	}
	r.no(r.c.Cancel(t.Context(), r.id, model.CancelTarget{Turn: a.Turn.ID}))
	r.until("botcore_turns_lost_total", is(1), r.tenant(), r.runtime(), "outcome=cancelled")
	go r.c.Work(t.Context(), r.id, RunnerHello{RunnerID: "other", MaxTurns: 1, Runtimes: map[string]model.RuntimeInfo{markRuntime: {Version: "v1"}}}, make(mail, 100))
	r.until("botcore_turns_lost_total", is(1), r.tenant(), r.runtime(), "outcome=failed")
}

// A turn that a runner handed back because it had to stop was not lost, unless nobody can
// go on with it.
func TestTurnsHandedBackAreNotLost(t *testing.T) {
	t.Parallel()
	r := newMetricsRig(t, dbtest.Open(t), nil)
	work, _ := r.work(r.id, "w", 1, markRuntime)
	a := r.begin(work)
	r.step(a, "k", model.EffectPure)
	_, e := r.c.GiveUp(t.Context(), r.id, a.Lease, nil, a.Turn.ID)
	r.no(e)
	a = r.accept(r.id, r.offered(work))
	r.until("botcore_turns_started_total", is(2))
	if n, found := sum(r.collect(), "botcore_turns_lost_total"); found && n > 0 {
		t.Errorf("%v turns count as lost; want none", n)
	}

	r = newMetricsRig(t, dbtest.Open(t), nil)
	bare := model.RuntimeInfo{Version: "v1"} // it can't replay
	in := make(mail, 100)
	r.calls.Go(func() {
		r.c.Work(r.Context(), r.id, RunnerHello{RunnerID: "w", MaxTurns: 1, Runtimes: map[string]model.RuntimeInfo{markRuntime: bare}}, in)
	})
	r.submit(r.thread(markRuntime, markTenant))
	o := r.offered(in)
	if _, _, e := r.c.AcceptTurn(t.Context(), r.id, o.Lease, o.Turn, bare); e != nil {
		t.Fatal(e)
	}
	_, e = r.c.GiveUp(t.Context(), r.id, o.Lease, nil, o.Turn)
	r.no(e)
	r.until("botcore_turns_lost_total", is(1), r.tenant(), r.runtime(), "outcome=failed")
}
