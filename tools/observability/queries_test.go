package observability

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql/parser"
)

// notShown are the metrics that the dashboard leaves out, and why. A new metric goes
// into a panel, or in here.
var notShown = map[string]string{}

// added are the labels that Prometheus itself gives every series.
var added = []string{"job", "instance"}

var reading = parser.NewParser(parser.Options{})

// checker knows what botcore has.
type checker struct {
	all map[string]metric
	// values are what a label can be, if operations.md lists that.
	values map[string][]string
	used   map[string]bool // metrics
}

func newChecker(t *testing.T) *checker {
	c := &checker{all: metrics(t), values: map[string][]string{}, used: map[string]bool{}}
	known := map[string]bool{}
	for _, m := range c.all {
		for _, l := range m.labels {
			known[l] = true
		}
	}
	for l := range known {
		row := lines(t, "`"+l+"` |")
		if l != "tenant_id" && l != "runtime_id" {
			c.values[l] = words(row[0][1])
		}
	}
	return c
}

// check says what is wrong with a query, and which labels its result can have.
func (c *checker) check(query string) (out []string, err error) {
	expr, err := reading.ParseExpr(query)
	if err != nil {
		return nil, err
	}
	var problems []error
	bad := func(format string, a ...any) { problems = append(problems, fmt.Errorf(format, a...)) }
	parser.Inspect(expr, func(node parser.Node, path []parser.Node) error {
		switch n := node.(type) {
		case *parser.VectorSelector:
			c.selector(n, path, bad)
		case *parser.AggregateExpr:
			has := c.labels(n.Expr)
			for _, l := range n.Grouping {
				if !slices.Contains(has, l) {
					bad("%s goes by %s, which nothing in it has", n, l)
				}
			}
		case *parser.BinaryExpr:
			if n.VectorMatching == nil {
				break
			}
			has := append(c.labels(n.LHS), c.labels(n.RHS)...)
			for _, l := range slices.Concat(n.VectorMatching.MatchingLabels, n.VectorMatching.Include) {
				if !slices.Contains(has, l) {
					bad("%s matches by %s, which nothing in it has", n, l)
				}
			}
		case *parser.Call:
			if n.Func.Name == "histogram_quantile" && !slices.Contains(c.labels(n.Args[1]), "le") {
				bad("%s has lost the label le", n)
			}
		}
		return nil
	})
	return c.labels(expr), errors.Join(problems...)
}

func (c *checker) selector(n *parser.VectorSelector, path []parser.Node, bad func(string, ...any)) {
	m, has, found := find(c.all, n.Name)
	if !found {
		bad("botcore has no series %q", n.Name)
		return
	}
	c.used[m.name] = true
	for _, l := range n.LabelMatchers {
		if l.Name == labels.MetricName || slices.Contains(added, l.Name) {
			continue
		}
		if !slices.Contains(has, l.Name) {
			bad("%s has no label %s", n.Name, l.Name)
		} else if values := c.values[l.Name]; values != nil && (l.Type == labels.MatchEqual || l.Type == labels.MatchNotEqual) && !slices.Contains(values, l.Value) {
			bad("%s of %s is never %q", l.Name, n.Name, l.Value)
		}
	}
	// From the inside to the outside: what is done with the numbers.
	rated, largest := false, false
	for i := len(path) - 1; i >= 0; i-- {
		switch p := path[i].(type) {
		case *parser.Call:
			switch p.Func.Name {
			case "rate", "increase", "irate":
				if m.kind == "gauge" {
					bad("%s of %s, which is a gauge", p.Func.Name, m.name)
				}
				rated = true
			}
		case *parser.AggregateExpr:
			if m.kind == "histogram" && !rated {
				bad("%s is added up over all time", n.Name)
			}
			if !m.database || largest {
				continue
			}
			if p.Op != parser.MAX {
				bad("every instance reports the same %s, so it needs max before %s", m.name, p.Op)
			}
			largest = true
			// Whoever goes on with the numbers needs one of each.
			for _, l := range m.labels {
				if outer := aggregation(path[:i]); outer != nil && outer.Op == parser.SUM && !slices.Contains(p.Grouping, l) {
					bad("%s leaves out %s before the sum", p, l)
				}
			}
		}
	}
	if m.database && !largest && !inside(path, "absent") {
		bad("every instance reports the same %s, so it needs max", m.name)
	}
}

// aggregation is the innermost one around a node with this path.
func aggregation(path []parser.Node) *parser.AggregateExpr {
	for i := len(path) - 1; i >= 0; i-- {
		if a, ok := path[i].(*parser.AggregateExpr); ok {
			return a
		}
	}
	return nil
}

func inside(path []parser.Node, function string) bool {
	return slices.ContainsFunc(path, func(n parser.Node) bool {
		c, ok := n.(*parser.Call)
		return ok && c.Func.Name == function
	})
}

// labels are those that the result of an expression can have.
func (c *checker) labels(e parser.Expr) (out []string) {
	switch e := e.(type) {
	case *parser.VectorSelector:
		_, has, _ := find(c.all, e.Name)
		return slices.Concat(has, added)
	case *parser.AggregateExpr:
		if e.Op == parser.TOPK || e.Op == parser.BOTTOMK {
			return c.labels(e.Expr)
		}
		if !e.Without {
			return e.Grouping
		}
		return slices.DeleteFunc(c.labels(e.Expr), func(l string) bool { return slices.Contains(e.Grouping, l) })
	case *parser.Call:
		for _, a := range e.Args {
			out = append(out, c.labels(a)...)
		}
		if e.Func.Name == "histogram_quantile" {
			out = slices.DeleteFunc(slices.Clone(out), func(l string) bool { return l == "le" })
		}
		return out
	default:
		for child := range parser.ChildrenIter(e) {
			if child, ok := child.(parser.Expr); ok {
				out = append(out, c.labels(child)...)
			}
		}
		return out
	}
}

// ---- the dashboard ----

type panel struct {
	ID          int
	Title, Type string
	Datasource  struct{ Type, UID string }
	GridPos     struct{ H, W, X, Y int }
	Targets     []struct {
		RefID, Expr, LegendFormat string
		Datasource                struct{ Type, UID string }
	}
}

type dashboard struct {
	Title, UID string
	Panels     []panel
	Templating struct {
		List []struct {
			Name, Type, Definition, AllValue string
			Query                            json.RawMessage
		}
	}
}

var (
	variable    = regexp.MustCompile(`\$\{?(\w+)\}?`)
	legendLabel = regexp.MustCompile(`\{\{\s*(\w+)\s*\}\}`)
	labelValues = regexp.MustCompile(`^label_values\((.*), (\w+)\)$`)
	labelIn     = regexp.MustCompile(`\$labels\.(\w+)`)
)

func TestDashboard(t *testing.T) {
	c := newChecker(t)
	text, err := os.ReadFile(repo + "deploy/observability/dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var d dashboard
	if err := json.Unmarshal(text, &d); err != nil {
		t.Fatal(err)
	}
	values := map[string]string{"__rate_interval": "5m", "__range": "1h"} // those of Grafana
	for _, v := range d.Templating.List {
		values[v.Name] = ".*"
	}
	fill := func(where, s string) string {
		return variable.ReplaceAllStringFunc(s, func(v string) string {
			name := variable.FindStringSubmatch(v)[1]
			if values[name] == "" {
				t.Errorf("%s: there is no variable %s", where, name)
			}
			return values[name]
		})
	}
	if values["datasource"] == "" || values["tenant_id"] == "" {
		t.Error("the dashboard has no variable for the data source or for the tenant")
	}
	for _, v := range d.Templating.List {
		if v.Type != "query" {
			continue
		}
		// The value for all also has to find the series without the label, because
		// BOTCORE_METRICS_TENANT_LABELS can be false.
		if v.AllValue != ".*" {
			t.Errorf("the variable %s has %q for all; want .*", v.Name, v.AllValue)
		}
		q := labelValues.FindStringSubmatch(v.Definition)
		if q == nil {
			t.Errorf("the variable %s asks %q", v.Name, v.Definition)
			continue
		}
		expr, err := reading.ParseExpr(fill(v.Name, q[1]))
		if err != nil {
			t.Errorf("the variable %s: %v", v.Name, err)
		} else if has := c.labels(expr); !slices.Contains(has, q[2]) {
			t.Errorf("the variable %s: %s has no label %s, only %v", v.Name, q[1], q[2], has)
		}
	}
	c.used = map[string]bool{}
	ids := map[int]bool{}
	for i, p := range d.Panels {
		if ids[p.ID] {
			t.Errorf("%s: another panel has the id %d", p.Title, p.ID)
		}
		ids[p.ID] = true
		for _, o := range d.Panels[:i] {
			a, b := p.GridPos, o.GridPos
			if a.X < b.X+b.W && b.X < a.X+a.W && a.Y < b.Y+b.H && b.Y < a.Y+a.H {
				t.Errorf("%s and %s are in the same place", p.Title, o.Title)
			}
		}
		if p.Type == "row" {
			continue
		}
		if len(p.Targets) == 0 || p.Datasource.UID != "${datasource}" {
			t.Errorf("%s asks nothing, or a certain data source", p.Title)
		}
		for _, q := range p.Targets {
			where := p.Title + " " + q.RefID
			if q.Datasource.UID != "${datasource}" {
				t.Errorf("%s asks a certain data source", where)
			}
			expr := fill(where, q.Expr)
			has, err := c.check(expr)
			if err != nil {
				t.Errorf("%s: %v", where, err)
				continue
			}
			for _, l := range legendLabel.FindAllStringSubmatch(q.LegendFormat, -1) {
				if !slices.Contains(has, l[1]) {
					t.Errorf("%s: the legend has %s, and the query doesn't", where, l[1])
				}
			}
			c.chosen(t, where, expr)
		}
	}
	for name := range c.all {
		why, left := notShown[name]
		if c.used[name] == left || left && why == "" {
			t.Errorf("%s has to be in a panel or in notShown with a reason, and not in both", name)
		}
	}
	for name := range notShown {
		if _, found := c.all[name]; !found {
			t.Errorf("notShown has %s, which botcore doesn't have", name)
		}
	}
}

// chosen checks that each series goes by the variables that it has a label for.
func (c *checker) chosen(t *testing.T, where, query string) {
	expr, err := reading.ParseExpr(query)
	if err != nil {
		t.Fatal(err)
	}
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		n, ok := node.(*parser.VectorSelector)
		if !ok {
			return nil
		}
		_, has, _ := find(c.all, n.Name)
		for _, l := range append([]string{"job"}, "tenant_id") {
			if l != "job" && !slices.Contains(has, l) {
				continue
			}
			if !slices.ContainsFunc(n.LabelMatchers, func(m *labels.Matcher) bool { return m.Name == l && m.Type == labels.MatchRegexp }) {
				t.Errorf("%s: %s doesn't go by the variable %s", where, n.Name, l)
			}
		}
		return nil
	})
}

// ---- the alerts ----

// alerts reads the file as Prometheus and promtool do.
func alerts(t *testing.T) []rulefmt.Rule {
	t.Helper()
	groups, errs := rulefmt.ParseFile(repo+"deploy/observability/alerts.yaml", false, model.UTF8Validation, reading, slog.New(slog.DiscardHandler))
	if len(errs) > 0 {
		t.Fatal(errors.Join(errs...))
	}
	var out []rulefmt.Rule
	for _, g := range groups.Groups {
		out = append(out, g.Rules...)
	}
	return out
}

func TestAlerts(t *testing.T) {
	c := newChecker(t)
	var got, want []string
	for _, r := range alerts(t) {
		has, err := c.check(r.Expr)
		if err != nil {
			t.Errorf("%s: %v", r.Alert, err)
		}
		for _, text := range r.Annotations {
			for _, l := range labelIn.FindAllStringSubmatch(text, -1) {
				if !slices.Contains(has, l[1]) {
					t.Errorf("%s says something of %s, which it doesn't have", r.Alert, l[1])
				}
			}
		}
		if s := r.Labels["severity"]; s != "critical" && s != "warning" {
			t.Errorf("%s has the severity %q", r.Alert, s)
		}
		wait := ""
		if r.For != 0 {
			wait = r.For.String()
		}
		got = append(got, fmt.Sprintf("| `%s` | `%s` | %s | %s |", r.Alert, strings.TrimSpace(r.Expr), wait, r.Annotations["summary"]))
	}
	for _, l := range lines(t, "`Botcore") {
		want = append(want, "| "+strings.Join(l, " | ")+" |")
	}
	if !slices.Equal(got, want) {
		t.Errorf("alerts.yaml and the table of the alerts in operations.md differ. By the file, the table is:\n%s\nand it is:\n%s",
			strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// What the check of a query finds.
func TestCheck(t *testing.T) {
	c := newChecker(t)
	for query, problem := range map[string]string{
		`rate(botcore_turns_ended_total[5m])`:                                             "",
		`sum by (le) (rate(botcore_turn_run_seconds_bucket[5m]))`:                         "",
		`sum by (status) (max by (tenant_id, status) (botcore_turns_unfinished))`:         "",
		`changes(max(botcore_store_generation)[10m:1m])`:                                  "",
		`rate(botcore_turns_finished_total[5m])`:                                          "no series",
		`botcore_turn_run_seconds`:                                                        "no series",
		`rate(botcore_turns_ended_total{thread="x"}[5m])`:                                 "no label thread",
		`rate(botcore_turns_ended_total{status="finished"}[5m])`:                          "never",
		`sum by (tenant_id) (rate(botcore_steps_total[5m]))`:                              "goes by tenant_id",
		`rate(botcore_runners[5m])`:                                                       "is a gauge",
		`sum(botcore_inbox_rows)`:                                                         "needs max",
		`botcore_inbox_rows`:                                                              "needs max",
		`sum(max by (status) (botcore_turns_unfinished))`:                                 "leaves out tenant_id",
		`histogram_quantile(0.5, sum(rate(botcore_turn_run_seconds_bucket[5m])))`:         "lost the label le",
		`sum by (le) (botcore_turn_run_seconds_bucket)`:                                   "over all time",
		`rate(botcore_busy_total[5m]) / on (cause) rate(botcore_step_attempts_total[5m])`: "matches by cause",
		`sum(rate(`: "parse error",
	} {
		_, err := c.check(query)
		if problem == "" && err != nil || problem != "" && (err == nil || !strings.Contains(err.Error(), problem)) {
			t.Errorf("%s: %v; want %q", query, err, problem)
		}
	}
}
