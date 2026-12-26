package observability

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const repo = "../../"

// metric is a line of the table of the metrics in operations.md. A test in
// server/internal/telemetry keeps that table equal to telemetry.Instruments(), which
// only the server can import.
type metric struct {
	name, kind string
	labels     []string
	database   bool // every instance reports the same number
}

var quoted = regexp.MustCompile("`([^`]*)`")

// words are what stands between backquotes.
func words(s string) (out []string) {
	for _, w := range quoted.FindAllStringSubmatch(s, -1) {
		out = append(out, w[1])
	}
	return out
}

// lines are the cells of the lines of operations.md that begin with a cell like this.
func lines(t *testing.T, begin string) (out [][]string) {
	t.Helper()
	doc, err := os.ReadFile(repo + "aspec/devops/operations.md")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(doc)) {
		if !strings.HasPrefix(line, "| "+begin) {
			continue
		}
		var cells []string
		for _, c := range strings.Split(strings.Trim(strings.TrimSpace(line), "|"), "|") {
			cells = append(cells, strings.TrimSpace(c))
		}
		out = append(out, cells)
	}
	if len(out) == 0 {
		t.Fatalf("operations.md has no line that begins with | %s", begin)
	}
	return out
}

func metrics(t *testing.T) map[string]metric {
	t.Helper()
	out := map[string]metric{}
	for _, c := range lines(t, "`botcore_") {
		if len(c) != 6 || c[4] != "database" && c[4] != "instance" {
			t.Fatalf("this is no line about a metric: %q", c)
		}
		m := metric{name: words(c[0])[0], kind: c[1], labels: words(c[3]), database: c[4] == "database"}
		out[m.name] = m
	}
	return out
}

// find is the metric that a series of Prometheus belongs to, and the labels that
// botcore gives such a series. TestNamesOfTheSeries checks it with a real botcore.
func find(all map[string]metric, series string) (m metric, labels []string, found bool) {
	if m, found = all[series]; found {
		return m, m.labels, m.kind != "histogram"
	}
	for _, end := range []string{"_bucket", "_sum", "_count"} {
		if base, ok := strings.CutSuffix(series, end); ok {
			if m, found = all[base]; found && m.kind == "histogram" {
				labels = slices.Clone(m.labels)
				if end == "_bucket" {
					labels = append(labels, "le")
				}
				return m, labels, true
			}
		}
	}
	return metric{}, nil, false
}
