package conformance

import (
	"bytes"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
)

// findLeaks has every deployment send its telemetry to the suite, and looks at the
// end for stored values in it and in botcore's log. The README says more.
var findLeaks = os.Getenv("CONFORMANCE_LEAKS") == "1"

// telemetry takes what botcore, its runners and its clients send with OTLP over
// HTTP. Each sends to a path of its own, so that a span says who made it.
type telemetry struct {
	url string

	mu      sync.Mutex
	sent    []sending
	secrets []string
}

// secret notes a text that must never be in the telemetry or the log.
func (c *telemetry) secret(text string) {
	if c == nil || text == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.Contains(c.secrets, text) {
		c.secrets = append(c.secrets, text)
	}
}

type sending struct {
	from string // "botcore", or the name of a runner or a client
	kind string // "traces", "metrics", or "page" for what /metrics said
	raw  []byte
}

// collect starts to take the telemetry of the deployment, and returns what botcore
// has to have in its environment. It is called before anything is started.
func (d *deployment) collect() []string {
	c := &telemetry{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, err := io.ReadAll(req.Body)
		path := strings.Split(strings.Trim(req.URL.Path, "/"), "/") // <from>/v1/<kind>
		if err != nil || len(path) != 3 || req.Header.Get("Content-Encoding") != "" || req.Header.Get("Content-Type") != "application/x-protobuf" {
			d.t.Errorf("telemetry that can't be read: %s with %v, %v", req.URL.Path, req.Header, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		c.sent = append(c.sent, sending{from: path[0], kind: path[2], raw: raw})
		c.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	c.url, d.telemetry = srv.URL, c
	d.t.Cleanup(srv.Close)
	if findLeaks {
		d.t.Cleanup(func() {
			d.noLeaks(d.t, d.stored())
			d.noNames(d.t)
		})
	}
	return []string{"OTEL_EXPORTER_OTLP_ENDPOINT=" + c.url + "/botcore", "OTEL_BSP_SCHEDULE_DELAY=100", "OTEL_METRIC_EXPORT_INTERVAL=1000"}
}

// address is where somebody sends its traces or its metrics to, or empty if nobody
// wants them.
func (c *telemetry) address(from, kind string) string {
	if c == nil {
		return ""
	}
	return c.url + "/" + from + "/v1/" + kind
}

func (c *telemetry) all() []sending {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sent)
}

// span is one that somebody sent.
type span struct {
	from, name        string
	trace, id, parent string
	kind              string
	links             []string // the ids of spans
	events            []string // their names
	attributes        map[string]any
	scope             string // of the instrumentation
	state             string // the tracestate
	flags             uint32 // of the trace, and whether the parent is somebody else's span
	failed            string // the message of a status that is an error
}

func (c *telemetry) spans(t *testing.T) (out []span) {
	t.Helper()
	for _, s := range c.all() {
		if s.kind != "traces" {
			continue
		}
		// It has the same form as the request.
		var data tracev1.TracesData
		if err := proto.Unmarshal(s.raw, &data); err != nil {
			t.Fatalf("the spans of %s: %v", s.from, err)
		}
		for _, resource := range data.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, sp := range scope.GetSpans() {
					out = append(out, toSpan(s.from, scope.GetScope().GetName(), sp))
				}
			}
		}
	}
	return out
}

func toSpan(from, scope string, sp *tracev1.Span) span {
	out := span{
		from: from, name: sp.GetName(), kind: strings.ToLower(strings.TrimPrefix(sp.GetKind().String(), "SPAN_KIND_")),
		trace: hex.EncodeToString(sp.GetTraceId()), id: hex.EncodeToString(sp.GetSpanId()), parent: hex.EncodeToString(sp.GetParentSpanId()),
		attributes: attributesOf(sp.GetAttributes()), scope: scope, state: sp.GetTraceState(), flags: sp.GetFlags(),
	}
	for _, e := range sp.GetEvents() {
		out.events = append(out.events, e.GetName())
	}
	for _, l := range sp.GetLinks() {
		out.links = append(out.links, hex.EncodeToString(l.GetSpanId()))
	}
	if sp.GetStatus().GetCode() == tracev1.Status_STATUS_CODE_ERROR {
		out.failed = sp.GetStatus().GetMessage()
	}
	return out
}

func attributesOf(all []*commonv1.KeyValue) map[string]any {
	out := map[string]any{}
	for _, a := range all {
		if s := a.GetValue().GetStringValue(); s != "" {
			out[a.GetKey()] = s
		} else {
			out[a.GetKey()] = a.GetValue().GetIntValue()
		}
	}
	return out
}

// counted is one number of a metric, for one set of labels.
type counted struct {
	from, scope string
	metric      string // the name, the unit and everything else that is the same for all its numbers
	labels      map[string]any
	// Of all that were sent. least is 0 if none was below that.
	last, most, least int64
	times             int // how often it was sent
}

// numbers returns the metrics that a runner or a client sent.
func (c *telemetry) numbers(t *testing.T, from string) (out []*counted) {
	t.Helper()
	for _, s := range c.all() {
		if s.kind != "metrics" || s.from != from {
			continue
		}
		var data metricsv1.MetricsData
		if err := proto.Unmarshal(s.raw, &data); err != nil {
			t.Fatalf("the metrics of %s: %v", s.from, err)
		}
		for _, resource := range data.GetResourceMetrics() {
			for _, scope := range resource.GetScopeMetrics() {
				for _, m := range scope.GetMetrics() {
					kind := "up-down counter"
					if m.GetSum().GetIsMonotonic() {
						kind = "counter"
					}
					if m.GetSum().GetAggregationTemporality() != metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
						kind = "other"
					}
					what := fmt.Sprintf("%s %s %s %q", m.GetName(), kind, m.GetUnit(), m.GetDescription())
					for _, p := range m.GetSum().GetDataPoints() {
						if _, whole := p.GetValue().(*metricsv1.NumberDataPoint_AsInt); !whole {
							what += " with fractions"
						}
						n := &counted{from: from, scope: scope.GetScope().GetName(), metric: what, labels: attributesOf(p.GetAttributes())}
						if i := slices.IndexFunc(out, func(o *counted) bool {
							return o.scope == n.scope && o.metric == what && maps.Equal(o.labels, n.labels)
						}); i >= 0 {
							n = out[i]
						} else {
							out = append(out, n)
						}
						n.last, n.most, n.least = p.GetAsInt(), max(n.most, p.GetAsInt()), min(n.least, p.GetAsInt())
						n.times++
					}
					if len(m.GetSum().GetDataPoints()) == 0 {
						out = append(out, &counted{from: from, metric: what + " without numbers"})
					}
				}
			}
		}
	}
	return out
}

// scrape keeps what /metrics says at the end of the deployment.
func (d *deployment) scrape() {
	res, err := direct.Get(d.url + "/metrics")
	if err != nil {
		select {
		case <-d.Process().Dead(): // a scenario has left it so
		default:
			d.t.Errorf("reading /metrics: %v", err)
		}
		return
	}
	defer res.Body.Close()
	page, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK || !bytes.Contains(page, []byte("botcore_")) {
		d.t.Errorf("/metrics: %d, %v, %q", res.StatusCode, err, page[:min(len(page), 200)])
	}
	d.telemetry.mu.Lock()
	defer d.telemetry.mu.Unlock()
	d.telemetry.sent = append(d.telemetry.sent, sending{from: "botcore", kind: "page", raw: page})
}

// noNames checks that no span and no metric, of botcore or of an SDK, has a name that
// somebody has chosen: of a tenant, a runtime or a runner, or another tier of a scope.
// There are identifiers for them, or nothing.
func (d *deployment) noNames(t *testing.T) {
	t.Helper()
	names := map[string]bool{}
	for _, runtime := range d.column("DISTINCT runtime FROM threads") {
		names[runtime] = true
	}
	for _, scope := range d.column("DISTINCT scope FROM threads") {
		for _, tier := range strings.Split(strings.Trim(scope, "/"), "/") {
			names[tier] = true
		}
	}
	sent := d.telemetry.all()
	for _, s := range sent {
		if s.from != "botcore" {
			names[s.from] = true // a runner or a client
		}
	}
	for _, found := range named(t, sent, slices.Sorted(maps.Keys(names))) {
		t.Error(found)
	}
}

// named says who has sent one of the names, and in what. A short name can be a part of
// any word. So it only counts as a whole text or as one between two slashes.
func named(t *testing.T, sent []sending, names []string) (found []string) {
	t.Helper()
	seen := map[string]bool{}
	for _, s := range sent {
		for text := range s.texts(t) {
			parts := strings.Split(text, "/")
			for _, name := range names {
				what := fmt.Sprintf("the name %q is in the %s of %s", name, s.kind, s.from)
				if !seen[what] && (text == name || slices.Contains(parts, name) || len(name) >= 8 && strings.Contains(text, name)) {
					seen[what] = true
					found = append(found, fmt.Sprintf("%s: %q", what, text))
				}
			}
		}
	}
	return found
}

var labelValue = regexp.MustCompile(`="((?:[^"\\]|\\.)*)"`)

// texts has every text in what was sent: the names of spans, attributes, events and
// everything else that has one. Of /metrics it has the values of the labels.
func (s sending) texts(t *testing.T) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	var data proto.Message
	switch s.kind {
	case "page":
		for _, m := range labelValue.FindAllStringSubmatch(string(s.raw), -1) {
			out[m[1]] = true
		}
		return out
	case "traces":
		data = &tracev1.TracesData{}
	default:
		data = &metricsv1.MetricsData{}
	}
	if err := proto.Unmarshal(s.raw, data); err != nil {
		t.Fatalf("the %s of %s: %v", s.kind, s.from, err)
	}
	if err := protorange.Range(data.ProtoReflect(), func(at protopath.Values) error {
		if text, ok := at.Index(-1).Value.Interface().(string); ok {
			out[text] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// noLeaks checks that none of the texts, nor a token or a grant, got out.
func (d *deployment) noLeaks(t *testing.T, texts []string) {
	t.Helper()
	d.telemetry.mu.Lock()
	texts = append(append(texts, d.token), d.telemetry.secrets...)
	d.telemetry.mu.Unlock()
	for _, found := range d.leaks(t, texts) {
		t.Error(found)
	}
}

// leaks looks for texts in all telemetry that was sent, where one could be a name, a
// label, an attribute or anything else, and in botcore's log. It says where it found
// one first. OTLP has text as it is, so the bytes say it all.
func (d *deployment) leaks(t *testing.T, texts []string) (found []string) {
	t.Helper()
	log, err := os.ReadFile(d.log)
	if err != nil {
		t.Fatal(err)
	}
	places := append(d.telemetry.all(), sending{from: "botcore", kind: "log", raw: log})
	for _, text := range texts {
		for _, p := range places {
			if i := bytes.Index(p.raw, []byte(text)); i >= 0 {
				found = append(found, fmt.Sprintf("%q is in the %s of %s: …%q…", text, p.kind, p.from, p.raw[max(0, i-150):min(len(p.raw), i+len(text)+50)]))
				break
			}
		}
	}
	t.Logf("looked for %d texts in %d sendings and the log", len(texts), len(places)-1)
	return found
}

var (
	// Texts are looked for in parts without what a log escapes.
	plain = regexp.MustCompile(`[^"\\\p{C}\x{80}-\x{10FFFF}]+`)
	// What the suite, or a script, names: ids, runtimes and runners, and the fields
	// of a script whose values are names.
	aName    = regexp.MustCompile(`^(` + ids.String() + `|.*\.w\d+)$`)
	nameKeys = map[string]bool{"op": true, "as": true, "key": true, "keys": true, "effect": true, "runtime": true, "bot": true,
		"queue": true, "kind": true, "gate": true, "role": true, "type": true, "id": true, "thread_id": true, "turn_id": true, "status": true}
	// What a script catches is stored as a code, and a span has the same codes.
	codes = map[string]bool{"lease_lost": true, "not_found": true, "unsupported_version": true, "outcome_unknown": true, "limit_exceeded": true,
		"has_children": true, "internal": true, "unavailable": true, "cancelled": true}
)

// stored returns every text of 8 characters or more that the deployment's threads
// have in an input, a result, an answer, an error, a ref, a label, a job or the data
// of an event. A shorter one could be part of anything. Words that are also a code or
// the key of a step are left out: a log may have those.
func (d *deployment) stored() []string {
	found := map[string]bool{}
	var add func(v any)
	add = func(v any) {
		switch v := v.(type) {
		case string:
			if inner, err := parse([]byte(v)); err == nil { // a script, or the result of a child
				if _, text := inner.(string); !text {
					add(inner)
					return
				}
			}
			for _, part := range plain.FindAllString(v, -1) {
				if part = strings.TrimSpace(part); len(part) >= 8 && !aName.MatchString(part) && !codes[part] {
					found[part] = true
				}
			}
		case []any:
			for _, one := range v {
				add(one)
			}
		case map[string]any:
			for k, field := range v {
				if !nameKeys[k] {
					add(field)
				}
			}
		}
	}
	for _, from := range []string{
		"key FROM turns", "CAST(input AS text) FROM turns", "CAST(result AS text) FROM turns", "error FROM turns", "CAST(value AS text) FROM steps", "error FROM steps",
		"CAST(payload AS text) FROM signals", "value FROM refs", "CAST(refs AS text) FROM bots", "CAST(labels AS text) FROM threads",
		"CAST(data AS text) FROM outbox", "CAST(data AS text) FROM events",
	} {
		for _, text := range d.column(from) {
			add(text)
		}
	}
	for _, key := range d.column("key FROM steps") {
		delete(found, key)
	}
	out := make([]string, 0, len(found))
	for text := range found {
		out = append(out, text)
	}
	slices.Sort(out)
	return out
}

// column reads one column of a whole table, without what is null.
func (d *deployment) column(from string) (out []string) {
	d.t.Helper()
	rows, err := d.db.Query("SELECT " + from) // the context of the test can be over
	if err != nil {
		d.t.Fatalf("%s: %v", from, err)
	}
	defer rows.Close()
	for rows.Next() {
		var text sql.NullString
		if err := rows.Scan(&text); err != nil {
			d.t.Fatalf("%s: %v", from, err)
		}
		if text.Valid {
			out = append(out, text.String)
		}
	}
	if err := rows.Err(); err != nil {
		d.t.Fatalf("%s: %v", from, err)
	}
	return out
}
