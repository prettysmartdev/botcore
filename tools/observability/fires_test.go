package observability

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/template"
)

// Each alert comes with series that it is about, and not with others. A value for each
// minute is written as in the tests of promtool: 0+1x10 is 0, 1, 2 and so on to 10, and
// _ is nothing.
func TestAlertsFire(t *testing.T) {
	type at struct {
		minute int
		fires  []string // with these labels
	}
	cases := []struct {
		alert, what, series string
		at                  []at
	}{
		{"BotcoreTurnsWait", "one tenant waits, at two instances", `
			botcore_turn_oldest_ready_seconds{instance="a", tenant_id="t_1"} 30+60x5
			botcore_turn_oldest_ready_seconds{instance="b", tenant_id="t_1"} 20+60x5
			botcore_turn_oldest_ready_seconds{instance="a", tenant_id="t_2"} 60x5`,
			[]at{{0, nil}, {1, []string{`{tenant_id="t_1"}`}}}},
		{"BotcoreLiveReadersHeldUp", "", `botcore_feed_oldest_transaction_seconds{instance="a"} 0 5 6`, []at{{1, nil}, {2, []string{`{}`}}}},
		{"BotcoreInboxStuck", "", `botcore_inbox_oldest_seconds{instance="a"} 0 10 11`, []at{{1, nil}, {2, []string{`{}`}}}},
		{"BotcoreOutboxStuck", "", `botcore_outbox_oldest_seconds{instance="a"} 0 300 301`, []at{{1, nil}, {2, []string{`{}`}}}},
		{"BotcoreTurnsLost", "a runner that is lost once", `
			botcore_runners{instance="a"} 1x80
			botcore_turns_lost_total{instance="a", tenant_id="t_1", runtime_id="r_1", outcome="taken_over"} _x9 1x60`,
			[]at{{12, nil}, {25, nil}, {60, nil}}},
		// Each tenant loses one turn. Every one of these counters is new, and none moves.
		{"BotcoreTurnsLost", "a runner that is lost again and again", `
			botcore_turns_lost_total{instance="a", tenant_id="t_1", runtime_id="r_1", outcome="taken_over"} _x9 1x60
			botcore_turns_lost_total{instance="a", tenant_id="t_2", runtime_id="r_1", outcome="taken_over"} _x13 1x60
			botcore_turns_lost_total{instance="b", tenant_id="t_3", runtime_id="r_1", outcome="failed"} _x17 1x60
			botcore_turns_lost_total{instance="b", tenant_id="t_4", runtime_id="r_1", outcome="failed"} _x21 1x60
			botcore_turns_lost_total{instance="b", tenant_id="t_5", runtime_id="r_2", outcome="failed"} 1x60`,
			[]at{{23, nil}, {24, []string{`{runtime_id="r_1"}`}}, {40, nil}}},
		{"BotcoreTurnsLost", "one tenant whose counter goes on", `
			botcore_turns_lost_total{instance="a", tenant_id="t_1", runtime_id="r_1", outcome="taken_over"} 5x10 6+1x30`,
			[]at{{10, nil}, {20, nil}, {30, []string{`{runtime_id="r_1"}`}}}},
		// The counter is there from the first one on.
		{"BotcoreUnknownOutcome", "the first one", `
			botcore_steps_total{instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} _x9 1x200
			botcore_runners{instance="a"} 1x210
			botcore_steps_total{instance="a", runtime_id="r_1", kind="step", effect="once", outcome="done"} 0+5x200`,
			[]at{{8, nil}, {9, []string{`{runtime_id="r_1"}`}}, {60, []string{`{runtime_id="r_1"}`}}, {80, nil}}},
		{"BotcoreUnknownOutcome", "another one", `
			botcore_steps_total{instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 3x89 4x200`,
			[]at{{80, nil}, {92, []string{`{runtime_id="r_1"}`}}, {155, nil}}},
		{"BotcoreUnknownOutcome", "nothing new for hours", `
			botcore_steps_total{instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 1x400`,
			[]at{{120, nil}, {240, nil}, {400, nil}}},
		{"BotcoreUnknownOutcome", "nothing new, and Prometheus read nothing for ten minutes", `
			botcore_runners{job="j", instance="a"} 1x199 _x10 1x200
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 1x199 _x10 1x200`,
			[]at{{199, nil}, {205, nil}, {211, nil}, {262, nil}, {265, nil}, {268, nil}, {300, nil}}},
		// The counter of the new process isn't there until it counts. Prometheus marks a
		// series as stale when it reads the instance and doesn't find it, or can't read it.
		{"BotcoreUnknownOutcome", "a restart and nothing new", `
			botcore_runners{job="j", instance="a"} 1x199 stale _x1 1x200
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 5x199 stale`,
			[]at{{199, nil}, {203, nil}, {230, nil}, {300, nil}}},
		{"BotcoreUnknownOutcome", "a restart and a new one", `
			botcore_runners{job="j", instance="a"} 1x199 stale _x1 1x200
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 5x199 stale _x9 1x200`,
			[]at{{199, nil}, {205, nil}, {211, []string{`{runtime_id="r_1"}`}}, {290, nil}}},
		{"BotcoreUnknownOutcome", "a restart, and the new counter gets to the old number", `
			botcore_runners{job="j", instance="a"} 1x199 stale _x1 1x200
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 1x199 stale _x9 1x200`,
			[]at{{199, nil}, {205, nil}, {211, []string{`{runtime_id="r_1"}`}}, {250, []string{`{runtime_id="r_1"}`}}, {290, nil}}},
		{"BotcoreUnknownOutcome", "a restart, and a new one much later", `
			botcore_runners{job="j", instance="a"} 1x199 stale _x1 1x300
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} 1x199 stale _x71 1x200`,
			[]at{{199, nil}, {270, nil}, {273, []string{`{runtime_id="r_1"}`}}, {320, []string{`{runtime_id="r_1"}`}}, {340, nil}}},
		{"BotcoreUnknownOutcome", "a new instance that has one from the start", `
			botcore_runners{job="j", instance="b"} 1x400
			botcore_runners{job="j", instance="a"} _x199 1x200
			botcore_steps_total{job="j", instance="a", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} _x199 1x200`,
			[]at{{198, nil}, {200, []string{`{runtime_id="r_1"}`}}, {280, nil}}},
		{"BotcoreTurnsLost", "nothing new, and Prometheus read nothing for ten minutes", `
			botcore_runners{job="j", instance="a"} 1x100 _x10 1x100
			botcore_turns_lost_total{job="j", instance="a", tenant_id="t_1", runtime_id="r_1", outcome="failed"} 5x100 _x10 5x100`,
			[]at{{100, nil}, {112, nil}, {120, nil}, {130, nil}, {200, nil}}},
		// After an upgrade where the instance is named for its place and not its process, and
		// scrape rules that add the version.
		{"BotcoreUnknownOutcome", "an instance whose series have another version now", `
			botcore_runners{job="j", instance="a", version="1"} 1x199 stale
			botcore_runners{job="j", instance="a", version="2"} _x200 1x200
			botcore_steps_total{job="j", instance="a", version="2", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} _x219 1x200`,
			[]at{{199, nil}, {210, nil}, {221, []string{`{runtime_id="r_1"}`}}, {285, nil}}},
		{"BotcoreTurnsLost", "an instance whose series have another version now", `
			botcore_runners{job="j", instance="a", version="1"} 1x99 stale
			botcore_runners{job="j", instance="a", version="2"} _x100 1x100
			botcore_turns_lost_total{job="j", instance="a", version="1", tenant_id="t_1", runtime_id="r_1", outcome="failed"} 0+1x99 stale
			botcore_turns_lost_total{job="j", instance="a", version="2", tenant_id="t_1", runtime_id="r_1", outcome="failed"} _x100 1+1x100`,
			[]at{{102, []string{`{runtime_id="r_1"}`}}, {130, []string{`{runtime_id="r_1"}`}}}},
		{"BotcoreUnknownOutcome", "two instances that only another label tells apart", `
			botcore_runners{job="j", pod="a"} 1x300
			botcore_runners{job="j", pod="b"} 1x300
			botcore_steps_total{job="j", pod="b", runtime_id="r_1", kind="step", effect="once", outcome="unknown"} _x99 1x200`,
			[]at{{90, nil}, {101, []string{`{runtime_id="r_1"}`}}, {170, nil}}},
		{"BotcoreTurnsLost", "two instances that only another label tells apart", `
			botcore_runners{job="j", pod="a"} 1x100
			botcore_runners{job="j", pod="b"} 1x100
			botcore_turns_lost_total{job="j", pod="b", tenant_id="t_1", runtime_id="r_1", outcome="failed"} 1+1x100`,
			[]at{{40, []string{`{runtime_id="r_1"}`}}}},
		{"BotcoreUnavailable", "for a while", `
			botcore_unavailable_total{instance="a", cause="database"} 1+3x4 13x60
			botcore_unavailable_total{instance="a", cause="cut_short"} 0+3x60`,
			[]at{{5, nil}, {20, nil}}},
		{"BotcoreUnavailable", "for long", `
			botcore_unavailable_total{instance="a", cause="database"} 1+3x60
			botcore_unavailable_total{instance="a", cause="cut_short"} 0+3x60`,
			[]at{{5, nil}, {20, []string{`{cause="database"}`}}}},
		{"BotcoreBusAway", "one of two instances", `
			botcore_bus_listening{instance="a"} 1x4 0x30
			botcore_bus_listening{instance="b"} 1x40`,
			[]at{{10, nil}, {16, []string{`{instance="a"}`}}}},
		{"BotcoreOldInstance", "one that was not replaced", `
			botcore_schema_outdated{instance="a"} 0x4 1x30
			botcore_schema_outdated{instance="b"} 0x4 1x2 stale
			botcore_schema_outdated{instance="c"} _x6 0x30`,
			[]at{{4, nil}, {8, nil}, {11, []string{`{instance="a"}`}}}},
		// The instances were replaced meanwhile.
		{"BotcoreGenerationRaised", "a restore", `
			botcore_store_generation{instance="a"} 7x20
			botcore_store_generation{instance="b"} _x24 8x40`,
			[]at{{20, nil}, {26, []string{`{}`}}, {40, nil}}},
		{"BotcoreNoMetrics", "no instance", `
			botcore_store_generation{instance="a"} 7x10 _x20`,
			[]at{{10, nil}, {16, nil}, {25, []string{`{}`}}}},
	}
	engine := promqltest.NewTestEngine(t, false, 5*time.Minute, 1_000_000)
	tested := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.alert+" "+tc.what, func(t *testing.T) {
			tested[tc.alert] = true
			rules := alerts(t)
			i := slices.IndexFunc(rules, func(r rulefmt.Rule) bool { return r.Alert == tc.alert })
			if i < 0 {
				t.Fatal("there is no such alert")
			}
			st := promqltest.LoadedStorage(t, "load 1m\n"+strings.Trim(tc.series, "\n"))
			for _, at := range tc.at {
				// An alert fires if its condition held in every minute of the time that it waits.
				held := map[string]int{}
				minutes := int(time.Duration(rules[i].For) / time.Minute)
				for m := at.minute - minutes; m <= at.minute; m++ {
					q, err := engine.NewInstantQuery(t.Context(), st, promql.NewPrometheusQueryOpts(false, 0, nil), rules[i].Expr, time.Unix(0, 0).Add(time.Duration(m)*time.Minute))
					if err != nil {
						t.Fatal(err)
					}
					got, err := q.Exec(t.Context()).Vector()
					if err != nil {
						t.Fatal(err)
					}
					for _, s := range got {
						held[s.Metric.String()]++
					}
					q.Close()
				}
				var fires []string
				for s, n := range held {
					if n == minutes+1 {
						fires = append(fires, s)
					}
				}
				slices.Sort(fires)
				if !slices.Equal(fires, at.fires) {
					t.Errorf("after %d minutes it fires with %v; want %v", at.minute, fires, at.fires)
				}
			}
		})
	}
	for _, r := range alerts(t) {
		if !tested[r.Alert] {
			t.Errorf("no case here has %s fire", r.Alert)
		}
	}
}

// A rule that can't be evaluated says nothing, also about what it could have found. So
// none may count on series that differ only by certain labels: here there are two of
// each that differ by one that botcore doesn't have, and with or without the instance.
func TestAlertsBearMoreSeries(t *testing.T) {
	engine := promqltest.NewTestEngine(t, false, 5*time.Minute, 1_000_000)
	var series strings.Builder
	for _, m := range metrics(t) {
		if m.kind == "histogram" {
			continue
		}
		own := ""
		for _, l := range m.labels {
			value := "x"
			if l == "outcome" {
				value = "unknown"
			}
			own += ", " + l + `="` + value + `"`
		}
		for _, more := range []string{`pod="a"`, `pod="b"`, `instance="a", pod="a"`, `instance="a", pod="b"`} {
			fmt.Fprintf(&series, "%s{job=\"j\", %s%s} _x59 1+1x60\n", m.name, more, own)
		}
	}
	st := promqltest.LoadedStorage(t, "load 1m\n"+series.String())
	for _, r := range alerts(t) {
		for _, minute := range []int{0, 60, 62, 70, 119, 125, 200} {
			q, err := engine.NewInstantQuery(t.Context(), st, promql.NewPrometheusQueryOpts(false, 0, nil), r.Expr, time.Unix(0, 0).Add(time.Duration(minute)*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := q.Exec(t.Context()).Vector(); err != nil {
				t.Errorf("%s after %d minutes: %v", r.Alert, minute, err)
			}
			q.Close()
		}
	}
}

// What an alert says is a sentence with each label that its series can have: an
// identifier, "other" for what has no series of its own, and none at all. There is none
// with BOTCORE_METRICS_TENANT_LABELS=false, and if a metric has too many series.
func TestAlertTexts(t *testing.T) {
	const minutes = 90.0
	says := map[string][3]string{
		"BotcoreTurnsWait": {
			"A thread of the tenant t_1 has been ready for 1m 30s. `botcore tenants t_1` prints the tenant's name.",
			"A thread of a tenant that has no series of its own has been ready for 1m 30s.",
			"A thread has been ready for 1m 30s.",
		},
		"BotcoreTurnsLost": {
			"Turns of the runtime r_1 have been losing their runner for 15 minutes. `botcore runtimes r_1` prints the runtime's name.",
			"Turns have been losing their runner for 15 minutes.",
			"Turns have been losing their runner for 15 minutes.",
		},
		"BotcoreUnknownOutcome": {
			"Steps of the runtime r_1 have ended with an unknown outcome in the last hour. `botcore runtimes r_1` prints the runtime's name.",
			"Steps have ended with an unknown outcome in the last hour.",
			"Steps have ended with an unknown outcome in the last hour.",
		},
	}
	c := newChecker(t)
	for _, r := range alerts(t) {
		has, err := c.check(r.Expr)
		if err != nil {
			t.Error(err)
		}
		for i, value := range []string{"_1", "other", ""} {
			with := map[string]string{}
			for _, l := range has {
				switch {
				case value == "_1":
					with[l] = l[:1] + value
				case value != "":
					with[l] = value
				}
			}
			for what, text := range r.Annotations {
				// As Prometheus does.
				defs := "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}"
				got, err := template.NewTemplateExpander(t.Context(), defs+text, r.Alert, template.AlertTemplateData(with, nil, "", promql.Sample{F: minutes}),
					0, nil, &url.URL{}, nil).Expand()
				if err != nil {
					t.Errorf("%s of %s: %v", what, r.Alert, err)
				}
				got = strings.TrimSpace(got)
				if want, ok := says[r.Alert]; ok && what == "description" && got != want[i] {
					t.Errorf("%s with %q says\n%q; want\n%q", r.Alert, value, got, want[i])
				}
				// Every other text with a label has to be in the list above.
				if _, ok := says[r.Alert]; !ok && (strings.Contains(text, "tenant_id") || strings.Contains(text, "runtime_id")) {
					t.Errorf("no text of %s is compared here", r.Alert)
				}
			}
		}
	}
}
