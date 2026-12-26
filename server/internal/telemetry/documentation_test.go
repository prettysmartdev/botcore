package telemetry_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// The table for operators has every metric, as it is.
func TestDocumentation(t *testing.T) {
	doc, err := os.ReadFile("../../../aspec/devops/operations.md")
	if err != nil {
		t.Fatal(err)
	}
	var got, want []string
	for _, line := range strings.Split(string(doc), "\n") {
		if strings.HasPrefix(line, "| `botcore_") {
			got = append(got, line)
		}
	}
	for _, i := range telemetry.Instruments() {
		labels := ""
		if len(i.Labels) > 0 {
			labels = "`" + strings.Join(i.Labels, "`, `") + "`"
		}
		about := "instance"
		if i.Database {
			about = "database"
		}
		want = append(want, "| `"+i.Name+"` | "+string(i.Kind)+" | "+strings.Trim(i.Unit, "{}")+" | "+labels+" | "+about+" | "+i.Help+" |")
	}
	if !slices.Equal(got, want) {
		t.Errorf("the table in operations.md must have these lines, and no others:\n%s", strings.Join(want, "\n"))
	}
}

// Every span and every attribute has its place in the description of the traces.
func TestDocumentationOfSpans(t *testing.T) {
	doc, err := os.ReadFile("../../../aspec/devops/operations.md")
	if err != nil {
		t.Fatal(err)
	}
	_, traces, _ := strings.Cut(string(doc), "\nTraces:\n")
	traces, _, _ = strings.Cut(traces, "\nSending both to a collector.")
	var spans strings.Builder // the first column of the table
	for line := range strings.Lines(traces) {
		if cells := strings.Split(line, "|"); len(cells) > 3 {
			spans.WriteString(cells[1])
		}
	}
	for _, name := range telemetry.SpanNames() {
		if !strings.Contains(spans.String(), "`"+name+"`") {
			t.Errorf("the table of the spans in operations.md doesn't have %s", name)
		}
	}
	for _, key := range telemetry.AttrKeys() {
		if !strings.Contains(traces, "`"+key+"`") {
			t.Errorf("operations.md doesn't say what %s is", key)
		}
	}
}
