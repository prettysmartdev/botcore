package wire_test

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// Each connection of a subscription is a span that is over when the first message
// is there, and each one that broke counts.
func TestSpansOfASubscription(t *testing.T) {
	tel := &wiretest.Telemetry{}
	open := func() (n int) {
		for _, s := range tel.Spans() {
			if !s.Ended {
				n++
			}
		}
		return n
	}
	f := &feeds{script: []func(func(string, int64)) error{
		func(send func(string, int64)) error { send("1.1", 1); return nil },
		func(func(string, int64)) error { return refuse(t, botcorev1.ErrorCode_ERROR_CODE_BUSY) },
		func(send func(string, int64)) error { send("1.2", 2); <-t.Context().Done(); return nil },
	}}
	_, h := botcorev1connect.NewClientServiceHandler(f)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c := wire.New(wire.Options{URL: srv.URL, TracerProvider: tel, MeterProvider: tel.Meters()})
	err := c.Subscribe(t.Context(), wire.Subscribe{Selector: wire.Selector{Thread: wiretest.ThreadID(1)}}, func(u wire.Update) bool {
		if open() != 0 {
			t.Error("a span is open while the stream is")
		}
		return u.Cursor != "1.2"
	})
	if err != nil {
		t.Fatal(err)
	}
	var failed []bool
	for i, s := range tel.Spans() {
		if s.Name != "client.subscribe" || !s.Ended || s.Attrs["botcore.attempt"] != int64(i+1) || s.Attrs["botcore.thread.id"] != string(wiretest.ThreadID(1)) {
			t.Errorf("%+v", s)
		}
		failed = append(failed, s.Error != "")
	}
	equal(t, "failed", failed, []bool{false, true, false})
	equal(t, "metrics", tel.Totals(), map[string]int64{"botcore_sdk_stream_restarts_total": 1})
}

// A tracestate that botcore wouldn't take is left out, and the trace goes on.
func TestLongTraceState(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := dial(s)
	for _, state := range []string{"a=1", "a=" + strings.Repeat("x", 250) + ",b=" + strings.Repeat("x", 250) + ",c=" + strings.Repeat("x", 250)} {
		ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": wiretest.Remote, "tracestate": state})
		if err := c.CancelTurn(ctx, "u"); err != nil {
			t.Fatal(err)
		}
	}
	var states []string
	for _, h := range s.Headers() {
		states = append(states, h.Get("Tracestate"))
	}
	equal(t, "tracestate", states, []string{"a=1", ""})
	equal(t, "traceparent", s.Parents("Cancel"), []string{wiretest.Remote, wiretest.Remote})
}

// Without a provider, a step costs a few small allocations besides its calls, and
// what a span would say about it is not even put together.
func TestTelemetryThatIsOffCostsNothing(t *testing.T) {
	tel := wire.New(wire.Options{URL: "http://localhost"}).Telemetry()
	ctx := context.Background()
	attrs := wire.Attrs{Thread: "th", Turn: "u", TenantID: "t_lmqmuyzth33n", RuntimeID: "r_txkeqhiinajd", Effect: "pure"}
	got := testing.AllocsPerRun(100, func() {
		_, s := tel.Step(ctx, wire.SpanStep, attrs)
		s.Set(wire.Attrs{Attempt: 1})
		s.End(wire.StatusFailed, core.ErrBusy)
	})
	if got > 3 {
		t.Errorf("a step's span has %v allocations", got)
	}
	if got := testing.AllocsPerRun(100, func() {
		tel.ThreadsHeld(0)
		tel.Reconnect()
		_ = wire.Untraced(wire.Within(ctx, ctx))
	}); got > 0 {
		t.Errorf("counting has %v allocations", got)
	}
}

// Several turns can be in one trace, so that doesn't say which one a context is of.
func TestWithin(t *testing.T) {
	type key struct{}
	for _, tel := range []*wiretest.Telemetry{{}, nil} {
		o := wire.Options{URL: "http://localhost"}
		if tel != nil {
			o.TracerProvider = tel
		}
		w := wire.New(o).Telemetry()
		stored := wire.TraceContext{Parent: wiretest.Remote}
		one, _ := w.Turn(context.Background(), stored, wire.Attrs{})
		two, _ := w.Turn(context.Background(), stored, wire.Attrs{})
		none, _ := w.Turn(context.Background(), wire.TraceContext{}, wire.Attrs{})
		step, _ := w.Step(one, wire.SpanStep, wire.Attrs{})
		of := trace.SpanContextFromContext
		for i, c := range []struct{ ctx, turn, want context.Context }{
			{one, one, one}, {step, one, step}, {step, two, two}, {context.Background(), one, one}, {step, none, none}, {none, none, none},
		} {
			in := context.WithValue(c.ctx, key{}, "v")
			got := wire.Within(in, c.turn)
			if !of(got).Equal(of(c.want)) || got.Value(key{}) != "v" {
				t.Errorf("%d: got %v with %v, want %v", i, of(got), got.Value(key{}), of(c.want))
			}
			// From there on it belongs to that turn.
			below, _ := w.Step(got, wire.SpanStep, wire.Attrs{})
			if again := wire.Within(below, c.turn); !of(again).Equal(of(below)) {
				t.Errorf("%d: what is below it is not of the turn", i)
			}
		}
	}
}

// Whatever a caller or botcore gives, a span has only ids, and so has the count of the
// turns. The same table is in the test for TypeScript.
func TestWhatASpanMayHave(t *testing.T) {
	tel := &wiretest.Telemetry{}
	w := wire.New(wire.Options{URL: "http://localhost", TracerProvider: tel}).Telemetry()
	id := string(wiretest.ThreadID(1))
	const tenant, runtime = "t_lmqmuyzth33n", "r_txkeqhiinajd"
	for _, c := range []struct {
		a    wire.Attrs
		want map[string]any
	}{
		{wire.Attrs{Thread: core.ThreadID(id), Turn: core.TurnID(id)}, map[string]any{"botcore.thread.id": id, "botcore.turn.id": id}},
		{wire.Attrs{Thread: "bct_1234567890abcdef_SECRETTOKENVALUE", Turn: "bct_12345678_0123456789abcdef0123456"}, nil},
		{wire.Attrs{Thread: core.ThreadID(strings.ToUpper(id[:35]) + "F"), Turn: core.TurnID(id + "0")}, nil},
		{wire.Attrs{Thread: core.ThreadID(id[:35] + "\n"), Turn: core.TurnID(strings.ReplaceAll(id, "-", "0"))}, nil},
		{wire.Attrs{TenantID: tenant, RuntimeID: runtime}, map[string]any{"botcore.tenant.id": tenant, "botcore.runtime.id": runtime}},
		{wire.Attrs{TenantID: runtime, RuntimeID: tenant}, nil},
		{wire.Attrs{TenantID: "acme", RuntimeID: "echo"}, nil},
		{wire.Attrs{TenantID: "t_acme", RuntimeID: "r_echo"}, nil},
		{wire.Attrs{TenantID: tenant + "x", RuntimeID: runtime + "\n"}, nil},
		{wire.Attrs{TenantID: "t_lmqmuyzth33N", RuntimeID: "r_txkeqhiinaj1"}, nil},
		{wire.Attrs{TenantID: "t_lmqmuyzth3 n", RuntimeID: "r_txkeqhiinaé"}, nil},
	} {
		_, s := w.Call(t.Context(), wire.SpanEvents, wire.Attrs{})
		s.Set(c.a)
		spans := tel.Spans()
		if got := spans[len(spans)-1].Attrs; len(got) != len(c.want) || len(got) > 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("%+v: got %q, want %q", c.a, got, c.want)
		}
		label := "other"
		if v, ok := c.want["botcore.runtime.id"]; ok {
			label = v.(string)
		}
		count := &wiretest.Telemetry{}
		wire.New(wire.Options{URL: "http://localhost", MeterProvider: count.Meters()}).Telemetry().TurnEnded(c.a.RuntimeID, wire.StatusDone)
		equal(t, "metrics", count.Totals(), map[string]int64{"botcore_sdk_turns_total{runtime_id=" + label + ",status=done}": 1})
	}
}

// The gauges are of all runners that record with one provider, and a program can set
// that after it has started them.
func TestGauges(t *testing.T) {
	tel := &wiretest.Telemetry{}
	a := wire.New(wire.Options{URL: "http://localhost", MeterProvider: tel.Meters()}).Telemetry()
	b := wire.New(wire.Options{URL: "http://localhost", MeterProvider: tel.Meters()}).Telemetry()
	wire.New(wire.Options{URL: "http://localhost", MeterProvider: tel.Meters()}).Telemetry().Reconnect() // a client has none
	a.ThreadsMax(3)
	b.ThreadsMax(4)
	b.ThreadsHeld(1)
	equal(t, "two runners", tel.Totals(), map[string]int64{"botcore_sdk_threads_max": 7, "botcore_sdk_threads_held": 1, "botcore_sdk_reconnects_total": 1})
	a.ThreadsMax(-3)
	b.ThreadsHeld(-1)
	equal(t, "one runner", tel.Totals(), map[string]int64{"botcore_sdk_threads_max": 4, "botcore_sdk_threads_held": 0, "botcore_sdk_reconnects_total": 1})

	c := wire.New(wire.Options{URL: "http://localhost"}).Telemetry()
	c.ThreadsMax(5)
	c.ThreadsHeld(2)
	late := &wiretest.Telemetry{}
	own := wire.New(wire.Options{URL: "http://localhost", MeterProvider: late.Meters()}).Telemetry() // it doesn't wait for the global one
	own.ThreadsMax(1)
	equal(t, "its own", late.Totals(), map[string]int64{"botcore_sdk_threads_max": 1, "botcore_sdk_threads_held": 0})
	otel.SetMeterProvider(late.Meters())
	equal(t, "set later", late.Totals(), map[string]int64{"botcore_sdk_threads_max": 6, "botcore_sdk_threads_held": 2})
	d := wire.New(wire.Options{URL: "http://localhost"}).Telemetry()
	d.ThreadsMax(3)
	d.ThreadsHeld(1)
	equal(t, "one that starts after that", late.Totals(), map[string]int64{"botcore_sdk_threads_max": 9, "botcore_sdk_threads_held": 3})
	c.ThreadsHeld(-2)
	c.ThreadsMax(-5)
	d.ThreadsHeld(-1)
	d.ThreadsMax(-3)
	own.ThreadsMax(-1)
	equal(t, "after the stop", late.Totals(), map[string]int64{"botcore_sdk_threads_max": 0, "botcore_sdk_threads_held": 0})
}

// What a provider's panic says can have anything in it, and so can the handler of
// errors panic.
func TestPanicOfAProviderIsReported(t *testing.T) {
	var said []string
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { said = append(said, err.Error()); panic("the handler too") }))
	defer otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))
	tel := &wiretest.Telemetry{Panics: "end"}
	_, s := wire.New(wire.Options{URL: "http://localhost", TracerProvider: tel}).Telemetry().Step(t.Context(), wire.SpanStep, wire.Attrs{})
	s.End(wire.StatusDone, nil)
	equal(t, "reports", said, []string{"botcore: a provider of telemetry panicked with a string while ending a span"})
}

// The SDKs have the same names, and operations.md has all of them. The keys are
// those that botcore uses, apart from the ones it has for itself. What kind a metric
// is, its unit and its labels are in the record that the conformance suite compares
// every SDK with, and here that is compared with operations.md.
func TestNamesOfTheTelemetry(t *testing.T) {
	read := func(file string) string {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	names := func(source, pattern string) []string {
		var out []string
		for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(source, -1) {
			out = append(out, m[1])
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	goes, ts, server := read("telemetry.go"), read("../../../ts/src/wire/telemetry.ts"), read("../../../server/internal/telemetry/trace.go")
	doc := read("../../../aspec/devops/operations.md")
	for what, pattern := range map[string]string{
		"metrics":    `"(botcore_sdk_\w+)"`,
		"attributes": `"(botcore\.[a-z.]+|error\.type)"`,
		"calls":      `"(client\.\w+)"`,
	} {
		all := names(goes, pattern)
		if len(all) == 0 {
			t.Errorf("found no %s", what)
		}
		equal(t, what+" of the SDK for TypeScript", names(ts, pattern), all)
		for _, name := range all {
			if !strings.Contains(doc, "`"+name+"`") {
				t.Errorf("operations.md doesn't have %s", name)
			}
			if what == "attributes" && !strings.Contains(server, `"`+name+`"`) {
				t.Errorf("botcore doesn't have the attribute %s", name)
			}
		}
	}

	record := read("../../../conformance/testdata/traces.json")
	rows := map[string]bool{}
	for _, m := range regexp.MustCompile(`"(botcore_sdk_\w+) (.+) \{\w+\} .* \{(.*)\}"`).FindAllStringSubmatch(record, -1) {
		var labels []string
		for _, l := range regexp.MustCompile(`"(\w+)\\":`).FindAllStringSubmatch(m[3], -1) {
			labels = append(labels, "`"+l[1]+"`")
		}
		row := fmt.Sprintf("| %s | `%s` | %s", m[2], m[1], strings.TrimLeft(strings.Join(labels, ", ")+" |", " "))
		if rows[m[1]] = true; !strings.Contains(doc, row) {
			t.Errorf("operations.md doesn't have the row %s", row)
		}
	}
	equal(t, "metrics of the record", slices.Sorted(maps.Keys(rows)), names(goes, `"(botcore_sdk_\w+)"`))
}

// Only telemetry.go calls a provider, because only that goes on if one panics. The
// configurations have the types, and nothing else has anything of OpenTelemetry.
func TestOnlyOneFileCallsAProvider(t *testing.T) {
	root := filepath.Join("..", "..")
	types := []string{"trace.TracerProvider", "metric.MeterProvider"}
	files := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || path == filepath.Join(root, "internal", "wire", "telemetry.go") ||
			strings.Contains(path, "wiretest") {
			return err
		}
		files++
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		names := map[string]bool{}
		for _, i := range f.Imports {
			if of, ours := strings.CutPrefix(strings.Trim(i.Path.Value, `"`), "go.opentelemetry.io/otel"); ours {
				if i.Name != nil || of != "/trace" && of != "/metric" {
					t.Errorf("%s imports %s", path, i.Path.Value)
				}
				names[strings.TrimPrefix(of, "/")] = true
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			s, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if x, ok := s.X.(*ast.Ident); ok && names[x.Name] && !slices.Contains(types, x.Name+"."+s.Sel.Name) {
				t.Errorf("%s uses %s.%s", path, x.Name, s.Sel.Name)
			}
			if s.Sel.Name == "Tracer" || s.Sel.Name == "Meter" {
				t.Errorf("%s calls %s of a provider", path, s.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil || files < 20 {
		t.Errorf("read %d files, %v", files, err)
	}
}
