//go:build unix

package cost

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

const testToken = "test-token-of-at-least-32-characters"

var (
	testRuntime = model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true, Park: true}}
	hi          = []model.Message{{Role: "user", Text: "hi"}}
)

// mail is the runner's side of its stream.
type mail chan model.Work

func (m mail) Send(_ context.Context, w model.Work) error { m <- w; return nil }

// telemetryModes are how botcore can be measured. In Unsampled, spans are exported
// and the caller's trace says that this turn has none.
var telemetryModes = []struct {
	name            string
	metrics, traces bool
	sampled         bool
}{
	{name: "Off"},
	{name: "Metrics", metrics: true},
	{name: "Unsampled", traces: true},
	{name: "Traced", traces: true, sampled: true},
	{name: "Both", metrics: true, traces: true, sampled: true},
}

// hotRig is a botcore whose sweeps and samples stay out of the way, and one runner
// that keeps its thread between the turns, as those of the SDKs do.
type hotRig struct {
	testing.TB
	app    *command.App
	id     command.Identity
	in     mail
	lease  model.Lease
	thread string
	trace  trace.SpanContext // of whoever submits
	after  func(part string) // if set, called after each part of a turn
}

func newHotRig(t testing.TB, at string, metrics, traces, sampled bool) *hotRig {
	t.Helper()
	cfg, _, err := config.Resolve(nil, func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": at, "BOTCORE_TOKEN": testToken, "BOTCORE_BUS": "poll", "BOTCORE_POLL_INTERVAL": "1h",
			"BOTCORE_SWEEP_INTERVAL": "10m", "BOTCORE_LEASE_TTL": "1h", "BOTCORE_TRACE_BACKGROUND_RATIO": "0"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	o := command.AppOptions{Logger: slog.New(slog.DiscardHandler), MetricsInterval: time.Hour}
	r := &hotRig{TB: t, in: make(mail, 100)}
	if metrics {
		o.MeterProvider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	}
	if traces {
		// A collector on this machine that throws everything away.
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/x-protobuf")
		}))
		t.Cleanup(hs.Close)
		to, err := otlptracehttp.New(t.Context(), otlptracehttp.WithEndpointURL(hs.URL))
		if err != nil {
			t.Fatal(err)
		}
		p := sdktrace.NewTracerProvider(sdktrace.WithBatcher(to)) // with the default sampler
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		o.TracerProvider = p
		if !sampled {
			r.trace = trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, Remote: true})
		}
	}
	if r.app, err = command.OpenApp(t.Context(), cfg, o); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.app.Close() })
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = r.app.Run(ctx) }()
	t.Cleanup(func() { stop(); <-done })
	var e *command.Error
	if r.id, e = r.app.Access.Identify(t.Context(), command.Credentials{Token: testToken, Version: command.ProtocolVersion}); e != nil {
		t.Fatal(e)
	}
	go func() {
		if e := r.app.Commands.Work(ctx, r.id, command.RunnerHello{RunnerID: "w", MaxTurns: 1, Runtimes: map[string]model.RuntimeInfo{"r": testRuntime}}, r.in); e != nil && ctx.Err() == nil {
			t.Error(e)
		}
	}()
	if r.thread, e = r.app.Commands.CreateThread(t.Context(), r.id, []string{"acme"}, nil, "r", ""); e != nil {
		t.Fatal(e)
	}
	return r
}

const (
	hotSteps  = 5
	hotEvents = 3
)

// turn is what a client and a runner ask for one turn: a submit, the start, some steps
// that each store events, and the end.
func (r *hotRig) turn(ctx context.Context) {
	c := r.app.Commands
	must := func(e *command.Error) {
		if e != nil {
			r.Fatal(e)
		}
	}
	part := func(name string) {
		if r.after != nil {
			r.after(name)
		}
	}
	calls := trace.ContextWithRemoteSpanContext(ctx, r.trace)
	_, e := c.Submit(calls, r.id, r.thread, hi, "", model.SubmitQueue)
	must(e)
	var o *model.Offer
	for o == nil {
		w := await.Get(r, "something for the runner", r.in)
		// The runner keeps the thread, so after the first turn it is only told to ask.
		if o = w.Offer; w.Wake != nil {
			o, e = c.NextTurn(ctx, r.id, r.lease, testRuntime)
			must(e)
		}
	}
	a, _, e := c.AcceptTurn(ctx, r.id, o.Lease, o.Turn, testRuntime)
	must(e)
	r.lease = a.Lease
	part("start")
	for i := range hotSteps {
		key := fmt.Sprint("step ", i)
		_, e = c.BeginStep(ctx, r.id, a.Lease, a.Turn.ID, key, model.StepSpec{Effect: model.EffectPure})
		must(e)
		part("begin step")
		events := make([]model.NewEvent, hotEvents)
		for i := range events {
			events[i] = model.NewEvent{Type: "message", Data: []byte(`{"text":"some words of a model"}`)}
		}
		_, e = c.CommitStep(ctx, r.id, a.Lease, a.Turn.ID, key, command.StepCommit{Value: []byte("1"), Events: events})
		must(e)
		part("commit step")
	}
	_, e = c.EndTurn(ctx, r.id, a.Lease, a.Turn.ID, command.TurnEnd{Status: model.TurnDone})
	must(e)
	part("end")
}

var hotDatabases = []struct {
	name string
	open func(testing.TB) *dbtest.DB
}{{"SQLite", dbtest.SQLite}, {"Postgres", dbtest.Postgres}}

// BenchmarkTelemetry is what one turn with 5 steps and 15 events takes in botcore, one
// after the other and without the network of clients and runners, with telemetry off
// and on. The allocations and the time on a processor are those of the whole process, so
// SQLite, what sends the spans and the collector that takes them are in there:
//
//	go test ./internal/telemetry/cost -run '^$' -bench Telemetry -benchtime 300x
//
// The differences are smaller than what a machine with other work makes of one run, so
// repeat the command and compare the medians.
func BenchmarkTelemetry(b *testing.B) {
	for _, d := range hotDatabases {
		for _, m := range telemetryModes {
			b.Run(d.name+"/"+m.name, func(b *testing.B) {
				db := d.open(b)
				if err := db.Migrate(b.Context()); err != nil {
					b.Fatal(err)
				}
				r := newHotRig(b, db.URL, m.metrics, m.traces, m.sampled)
				for range 20 {
					r.turn(b.Context())
				}
				took := make([]time.Duration, 0, b.N)
				worked := cpu(b)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					began := time.Now()
					r.turn(b.Context())
					took = append(took, time.Since(began))
				}
				b.StopTimer()
				worked = cpu(b) - worked
				slices.Sort(took)
				b.ReportMetric(float64(took[len(took)/2].Microseconds()), "p50-µs")
				b.ReportMetric(float64(worked.Microseconds())/float64(b.N), "cpu-µs/op")
			})
		}
	}
}

// cpu is how long this process has been on a processor.
func cpu(t testing.TB) time.Duration {
	t.Helper()
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		t.Fatal(err)
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// BenchmarkCreateThread is what a new thread takes of a tenant that is known, and of
// one that has to be stored with its identifier first:
//
//	go test ./internal/telemetry/cost -run '^$' -bench CreateThread -benchtime 1000x
func BenchmarkCreateThread(b *testing.B) {
	for _, d := range hotDatabases {
		for _, known := range []bool{true, false} {
			name := d.name + "/KnownTenant"
			if !known {
				name = d.name + "/NewTenant"
			}
			b.Run(name, func(b *testing.B) {
				db := d.open(b)
				if err := db.Migrate(b.Context()); err != nil {
					b.Fatal(err)
				}
				r := newHotRig(b, db.URL, false, false, false)
				took := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for i := range b.N {
					tenant := "acme"
					if !known {
						tenant = fmt.Sprint("tenant-", i)
					}
					began := time.Now()
					if _, e := r.app.Commands.CreateThread(b.Context(), r.id, []string{tenant}, nil, "r", ""); e != nil {
						b.Fatal(e)
					}
					took = append(took, time.Since(began))
				}
				b.StopTimer()
				slices.Sort(took)
				b.ReportMetric(float64(took[len(took)/2].Microseconds()), "p50-µs")
			})
		}
	}
}

// Telemetry asks the database nothing for a turn or a new thread. Each part of them has
// as many round trips to Postgres with it as without.
func TestTelemetryHasNoRoundTrips(t *testing.T) {
	var without map[string]int64
	for _, m := range telemetryModes {
		db := dbtest.Postgres(t)
		if err := db.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		at, trips := counting(t, db.URL)
		r := newHotRig(t, at, m.metrics, m.traces, m.sampled)
		for range 10 { // the statements are prepared by then
			r.turn(t.Context())
		}
		// Botcore has other work at the same time, which can only add to a part. So the
		// least of many is what the part itself needs.
		least := map[string]int64{}
		last := trips.Load()
		r.after = func(part string) {
			now := trips.Load()
			if n, ok := least[part]; !ok || now-last < n {
				least[part] = now - last
			}
			last = now
		}
		for range 60 {
			r.turn(t.Context())
		}
		for range 60 {
			last = trips.Load()
			if _, e := r.app.Commands.CreateThread(t.Context(), r.id, []string{"acme"}, nil, "r", ""); e != nil {
				t.Fatal(e)
			}
			r.after("new thread")
		}
		t.Logf("%-9s %v", m.name, least)
		if m.name == "Off" {
			without = least
		}
		if !maps.Equal(least, without) || len(least) != 5 || slices.Contains(slices.Collect(maps.Values(least)), 0) {
			t.Errorf("%s has these round trips: %v; want %v, as without telemetry", m.name, least, without)
		}
	}
}

// counting is the same database behind something that counts the round trips: the
// messages Sync and Query, after each of which Postgres answers.
func counting(t testing.TB, dbURL string) (string, *atomic.Int64) {
	t.Helper()
	at, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	to := at.Host
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	at.Host = ln.Addr().String()
	var trips atomic.Int64
	go func() {
		for {
			app, err := ln.Accept()
			if err != nil {
				return
			}
			db, err := net.Dial("tcp", to)
			if err != nil {
				_ = app.Close()
				continue
			}
			go func() { _, _ = io.Copy(app, db); _ = app.Close() }()
			go func() {
				defer db.Close()
				counted := io.TeeReader(app, db)
				var head [5]byte
				// The first message has no type, and says its length alone.
				for kind := head[:0:5]; ; kind = head[:1] {
					if _, err := io.ReadFull(counted, head[:len(kind)+4]); err != nil {
						return
					}
					length := int64(binary.BigEndian.Uint32(head[len(kind):]))
					if len(kind) == 1 && strings.ContainsRune("SQ", rune(head[0])) {
						trips.Add(1)
					}
					if _, err := io.CopyN(io.Discard, counted, length-4); err != nil {
						return
					}
				}
			}()
		}
	}()
	return at.String(), &trips
}
