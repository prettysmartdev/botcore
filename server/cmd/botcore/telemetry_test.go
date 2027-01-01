package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

func TestWhatIsExported(t *testing.T) {
	const at = "http://collector:4318"
	for _, tc := range []struct {
		env             map[string]string
		traces, metrics bool
		refused         string // in the error
	}{
		{env: nil},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at}, traces: true, metrics: true},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": at}, traces: true},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_METRICS_EXPORTER": "none"}, traces: true},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_METRICS_EXPORTER": "prometheus"}, traces: true},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_METRICS_EXPORTER": "prometheus, otlp"}, traces: true, metrics: true},
		{env: map[string]string{"OTEL_TRACES_EXPORTER": "otlp"}},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}}, // for others: nothing goes out
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"}, traces: true, metrics: true},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"}, refused: "4318"},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "grpc"}, refused: "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"},
		{env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "collector:4318"}, refused: "OTEL_EXPORTER_OTLP_ENDPOINT"},
		{env: map[string]string{"OTEL_TRACES_EXPORTER": "jaeger"}, refused: "OTEL_TRACES_EXPORTER"},
	} {
		getenv := func(k string) string { return tc.env[k] }
		traces, err := exports(getenv, "TRACES")
		metrics, err2 := exports(getenv, "METRICS")
		err = errors.Join(err, err2)
		if tc.refused != "" {
			if err == nil || !strings.Contains(err.Error(), tc.refused) || !errors.Is(err, command.ErrConfig) {
				t.Errorf("%v: %v; want an error with %s", tc.env, err, tc.refused)
			}
		} else if err != nil || traces != tc.traces || metrics != tc.metrics {
			t.Errorf("%v: traces %v, metrics %v, %v", tc.env, traces, metrics, err)
		}
	}
	off, err := newTelemetry(t.Context(), func(k string) string {
		return map[string]string{"OTEL_SDK_DISABLED": "true", "OTEL_EXPORTER_OTLP_ENDPOINT": "nonsense"}[k]
	}, "v1", slog.New(slog.DiscardHandler))
	if err != nil || off.meter != nil || off.tracer != nil || off.metrics != nil {
		t.Errorf("disabled: %+v, %v", off, err)
	}
	off.finish(t.Context())
}

// collector takes what is exported.
type collector struct {
	mu  sync.Mutex
	got map[string]string // all bodies by the path
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	in := io.Reader(r.Body)
	if r.Header.Get("Content-Encoding") == "gzip" {
		in, _ = gzip.NewReader(in)
	}
	b, _ := io.ReadAll(in)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.got[r.URL.Path] += string(b)
	w.Header().Set("Content-Type", "application/x-protobuf")
}

func get(t *testing.T, url string) string {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %s, %v\n%s", url, res.Status, err, b)
	}
	return string(b)
}

// The binary sends what is left when it stops, and has the metrics on its port.
func TestTelemetry(t *testing.T) {
	c := &collector{got: map[string]string{}}
	hs := httptest.NewServer(c)
	defer hs.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", hs.URL)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=hush-env,service.name=hush-name,service.instance.id=hush-id")
	cfg := migrated(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	i, err := new(binary).open(ctx, cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- i.Run(ctx) }()
	page := get(t, "http://"+i.Addr()+"/metrics")
	for _, want := range []string{"# HELP botcore_db_connections ", "# TYPE botcore_db_connection_waits_total counter",
		`botcore_db_connections_max{pool="write"} 1`} {
		if !strings.Contains(page, want) {
			t.Errorf("/metrics has no %s:\n%s", want, page)
		}
	}
	if get(t, "http://"+i.Addr()+"/livez") != "alive\n" {
		t.Error("/livez doesn't say that it is alive")
	}
	// The last interval for metrics is far away, and so is the next batch of spans.
	var made struct {
		ThreadID string `json:"threadId"`
	}
	call := func(name, body string, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", "http://"+i.Addr()+"/botcore.v1.ClientService/"+name, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer a-long-token-of-the-tests")
		req.Header.Set("Botcore-Protocol-Version", command.ProtocolVersion)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if err := json.NewDecoder(res.Body).Decode(out); err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("%s: %s, %v", name, res.Status, err)
		}
	}
	call("CreateThread", `{"scope": ["acme"], "runtime": "echo"}`, &made)
	call("Submit", `{"threadId": "`+made.ThreadID+`", "input": [{"role": "user", "text": "secret words"}]}`, new(any))
	// Whoever may read the metrics learns no name.
	page = get(t, "http://"+i.Addr()+"/metrics")
	if !regexp.MustCompile(`(?m)^botcore_turns_submitted_total\{.*tenant_id="t_[0-9a-f]{16}"\} 1$`).MatchString(page) {
		t.Errorf("/metrics doesn't have the turn:\n%s", page)
	}
	if strings.Contains(page, "acme") || strings.Contains(page, "echo") {
		t.Errorf("/metrics names the tenant or the runtime:\n%s", page)
	}
	// Nor what the environment says about the service, or which build this is.
	for _, not := range []string{"hush", "target_info", "otel_scope", "service", "telemetry_sdk", "version"} {
		if strings.Contains(page, not) {
			t.Errorf("/metrics has %q:\n%s", not, page)
		}
	}
	// But who has a token can ask for the one behind an identifier.
	id := regexp.MustCompile(`tenant_id="(t_[^"]*)"`).FindStringSubmatch(page)[1]
	var names struct{ Tenants []struct{ ID, Name string } }
	call("ListTenants", `{"ids": ["`+id+`"]}`, &names)
	if len(names.Tenants) != 1 || names.Tenants[0].ID != id || names.Tenants[0].Name != "acme" {
		t.Errorf("the tenant %s is %+v", id, names)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, want := range []string{"botcore_turns_submitted_total", "service.instance.id", "deployment.environment.name", "hush-env", "service.version"} {
		if !strings.Contains(c.got["/v1/metrics"], want) {
			t.Errorf("the collector got no %s", want)
		}
	}
	if strings.Contains(c.got["/v1/metrics"], "acme") {
		t.Error("the collector got the name of the tenant with the metrics")
	}
	if spans := c.got["/v1/traces"]; !strings.Contains(spans, "submit") || !strings.Contains(spans, made.ThreadID) || strings.Contains(spans, "secret") {
		t.Errorf("the collector got the spans %q", spans)
	} else if !strings.Contains(spans, id) || strings.Contains(spans, "acme") || strings.Contains(spans, "echo") {
		t.Errorf("the collector got the spans %q; want the identifier %s and no names", spans, id)
	}
}

// A collector that takes nothing holds nothing up, not even the end.
func TestCollectorThatHangs(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0") // and nobody accepts
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+ln.Addr().String())
	cfg := migrated(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	i, err := new(binary).open(ctx, cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- i.Run(ctx) }()
	get(t, "http://"+i.Addr()+"/livez")
	began := time.Now()
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
	if took := time.Since(began); took > 20*time.Second {
		t.Errorf("the stop took %v", took)
	}
}

// If botcore can't start, it says why at once, also if a collector doesn't answer, and
// is gone soon after.
func TestCollectorThatHangsAtAStart(t *testing.T) {
	refuses := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer refuses.Close()
	hangs, err := net.Listen("tcp", "127.0.0.1:0") // and nobody accepts
	if err != nil {
		t.Fatal(err)
	}
	defer hangs.Close()
	db := "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	for what, collector := range map[string]string{"hangs": "http://" + hangs.Addr().String(), "refuses": refuses.URL} {
		// The port is taken, by this test.
		cmd := exec.Command(os.Args[0], "serve", "--listen", hangs.Addr().String())
		cmd.Env = append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1", "BOTCORE_DATABASE_URL="+db, "BOTCORE_INSTALLATION_KEY="+dbtest.Key.Reveal(), "OTEL_EXPORTER_OTLP_ENDPOINT="+collector)
		migrate := exec.Command(os.Args[0], "migrate")
		migrate.Env = cmd.Env
		if out, err := migrate.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var said time.Duration
		var log strings.Builder
		for lines := bufio.NewScanner(stderr); lines.Scan(); {
			log.WriteString(lines.Text() + "\n")
			if said == 0 && strings.Contains(lines.Text(), "botcore serve: ") {
				said = time.Since(began)
			}
		}
		err = cmd.Wait()
		if took := time.Since(began); cmd.ProcessState.ExitCode() != 1 || said == 0 || said > 1500*time.Millisecond || took > 5*time.Second {
			t.Errorf("a collector that %s: %v after %v, and it said why after %v:\n%s", what, err, took, said, &log)
		}
	}
}

func migrated(t *testing.T) config.Config {
	t.Helper()
	cfg, _, err := config.Resolve([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": "a-long-token-of-the-tests", "BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	if err := command.Migrate(t.Context(), cfg, io.Discard); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// "botcore dev" has them too, and its log says nothing of how they are made.
func TestDevMetrics(t *testing.T) {
	p, d := dev(t, t.TempDir())
	if log := p.log.String(); !strings.Contains(log, "botcore is serving") || strings.Contains(log, "Meter") {
		t.Errorf("the log is\n%s", log)
	}
	if !regexp.MustCompile(`(?m)^botcore_db_connections_max\{.*\} \d+$`).MatchString(get(t, d.URL+"/metrics")) {
		t.Error("there are no metrics")
	}
	p.end(t)
}

// One line says that the collector is away, and not one for each batch.
func TestComplaints(t *testing.T) {
	var out strings.Builder
	c := &complaints{log: slog.New(slog.NewTextHandler(&out, nil))}
	var h otel.ErrorHandler = c
	for range 5 {
		h.Handle(errors.New("refused"))
	}
	if n := strings.Count(out.String(), "\n"); n != 1 {
		t.Errorf("%d lines:\n%s", n, &out)
	}
	c.last = c.last.Add(-complainEvery)
	h.Handle(errors.New("refused"))
	if !strings.Contains(out.String(), "more=4") {
		t.Errorf("the log is\n%s", &out)
	}
}

// With BOTCORE_OPS_LISTEN, the binary has the metrics and the state only there, and
// without a token.
func TestMetricsAtAnAddressOfTheirOwn(t *testing.T) {
	cfg := migrated(t)
	cfg.OpsListen = "127.0.0.1:0"
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	i, err := new(binary).open(ctx, cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	in := i.(interface{ OpsAddr() string })
	ops, api := "http://"+in.OpsAddr(), "http://"+i.Addr()
	done := make(chan error, 1)
	go func() { done <- i.Run(ctx) }()
	if page := get(t, ops+"/metrics"); !strings.Contains(page, "\nbotcore_db_connections_max{") {
		t.Errorf("/metrics is\n%s", page)
	}
	if _, err := http.Get(api + "/botcore.v1.ClientService/GetThread"); err != nil { // without a token
		t.Fatal(err)
	}
	if page := get(t, ops+"/metrics"); strings.Contains(page, "\nbotcore_calls_total{") || !strings.Contains(page, "\nbotcore_schema_outdated") {
		t.Errorf("before the first call, /metrics is\n%s", page)
	}
	call, err := http.NewRequest("POST", api+"/botcore.v1.ClientService/ListThreads", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	call.Header.Set("Botcore-Protocol-Version", command.ProtocolVersion)
	call.Header.Set("Content-Type", "application/json")
	call.Header.Set("Authorization", "Bearer "+cfg.Token)
	if res, err := http.DefaultClient.Do(call); err != nil {
		t.Fatal(err)
	} else {
		_ = res.Body.Close()
	}
	if page := get(t, ops+"/metrics"); !regexp.MustCompile(`(?m)^botcore_calls_total\{.*kind="unary".*\} 1$`).MatchString(page) {
		t.Errorf("after a call, /metrics is\n%s", page)
	}
	if text := get(t, ops+"/livez"); text != "alive\n" {
		t.Errorf("/livez says %q", text)
	}
	status := func(url string) int {
		res, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}
	for _, path := range []string{"/metrics", "/livez", "/readyz"} {
		if got := status(api + path); got != http.StatusNotFound {
			t.Errorf("%s at the address of the API: %d", path, got)
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// A page counts among those that are answered at once until its caller has it, not
// only while it is made.
func TestMetricsPagesAtOnce(t *testing.T) {
	tel, err := newTelemetry(t.Context(), func(string) string { return "" }, "test", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer tel.finish(t.Context())
	// More than the buffers of a connection take.
	long := strings.Repeat("x", 1000)
	for n := range 20 {
		c, err := tel.meter.Meter("test").Int64Counter(fmt.Sprint("large", n))
		if err != nil {
			t.Fatal(err)
		}
		for i := range 1500 {
			c.Add(t.Context(), 1, metric.WithAttributes(attribute.String("name", fmt.Sprint(i, long))))
		}
	}
	srv := httptest.NewServer(tel.metrics)
	defer srv.Close()
	ask := func() *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept-Encoding", "identity")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	var unread []*http.Response
	for range scrapes {
		res := ask()
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatal(res.Status)
		}
		unread = append(unread, res)
	}
	// Long enough to make a page many times.
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		res := ask()
		_ = res.Body.Close()
		if res.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("one more than %d gets %s", scrapes, res.Status)
		}
	}
	// Each one that ends makes room, whether its caller read the page or went away.
	_ = unread[0].Body.Close()
	if n, err := io.Copy(io.Discard, unread[1].Body); err != nil || n < 20<<20 {
		t.Errorf("a page that is read late has %d bytes, %v", n, err)
	}
	await.Until(t, "room for one more", func() bool {
		res := ask()
		_ = res.Body.Close()
		return res.StatusCode == http.StatusOK
	})
}
