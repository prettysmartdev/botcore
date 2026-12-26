package telemetry_test

import (
	"fmt"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// hidden stands for the identifiers that botcore makes: they don't show the name.
type hidden struct{}

func (hidden) Tenant(name string) string  { return hide("t_", name) }
func (hidden) Runtime(name string) string { return hide("r_", name) }
func (hidden) Runner(name string) string  { return hide("rn_", name) }

func hide(prefix, name string) string {
	h := fnv.New64a()
	h.Write([]byte(name))
	return fmt.Sprintf("%s%x", prefix, h.Sum64())
}

// Only names.go makes a label for a tenant or a runtime.
func TestOnlyOnePlaceNamesTenants(t *testing.T) {
	keys := regexp.MustCompile(`Label(Tenant|Runtime)\b|"(tenant|runtime)_id"`)
	made := regexp.MustCompile(`attribute\.|metric\.With`)
	files := 0
	err := filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		text, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files++
		dir, name := filepath.Split(path)
		own := strings.HasSuffix(filepath.Clean(dir), "telemetry")
		for i, line := range strings.Split(string(text), "\n") {
			if !keys.MatchString(line) || strings.HasPrefix(strings.TrimSpace(line), "//") || own && name == "names.go" {
				continue
			}
			// The definitions name the label, and make none.
			if !own || name != "metrics.go" || made.MatchString(line) {
				t.Errorf("%s:%d has a label for a tenant or a runtime; only the methods in telemetry/names.go may make one:\n%s", path, i+1, line)
			}
		}
		return nil
	})
	if err != nil || files < 50 {
		t.Fatalf("looked at %d files: %v", files, err)
	}
}

// series counts those of each metric, and has the values of all labels.
func series(t *testing.T, reader sdkmetric.Reader) (count map[string]int, values map[string]bool) {
	t.Helper()
	var got metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	count, values = map[string]int{}, map[string]bool{}
	for _, m := range got.ScopeMetrics[0].Metrics {
		sets := attributeSets(t, m.Data)
		count[m.Name] = len(sets)
		for _, set := range sets {
			for _, kv := range set.ToSlice() {
				values[kv.Value.Emit()] = true
			}
		}
	}
	return count, values
}

// However many tenants there are, and whatever runtimes clients make up, there is an
// end to the series.
func TestCardinality(t *testing.T) {
	const tenants = 5000
	for _, labels := range []bool{true, false} {
		reader := sdkmetric.NewManualReader()
		m, err := telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), labels, hidden{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		if most := m.MostTenants(ctx); labels != (most > 0) || most*3+3 > 2000 {
			t.Errorf("with tenant labels %v, the database may name %d tenants", labels, most)
		}
		for i := range tenants {
			tenant := fmt.Sprint("tenant-", i)
			m.TurnSubmitted(ctx, tenant, telemetry.OriginAPI)
			m.TurnStarted(ctx, tenant, "r")
			m.TurnQueued(ctx, tenant, "r", time.Second)
			m.TurnEnded(ctx, tenant, "", "cancelled")
			m.TurnRan(ctx, tenant, "r", time.Second)
			m.TurnLost(ctx, tenant, "r", telemetry.LostFailed)
		}
		count, values := series(t, reader)
		for name, n := range count {
			if n > 2000 || !labels && n > 1 {
				t.Errorf("with tenant labels %v, %s has %d series", labels, name, n)
			}
		}
		for v := range values {
			if strings.Contains(v, "tenant") {
				t.Fatalf("a label is %q", v)
			}
		}
		if !values[telemetry.Other] {
			t.Error("a runtime that nobody has isn't called other")
		}
	}
}
