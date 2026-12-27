package e2e

import (
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/e2e/report"
)

// The suite judges what it prints. This one needs no cluster.
func TestBounds(t *testing.T) {
	const lost = "fragile turn t is failed: the turn lost its runner and its runtime can't replay"
	down := allowed{errors: true, lost: true, submit: downSubmit, silence: downSilence, reloads: 3}
	for _, c := range []struct {
		what string
		a    allowed
		rep  report.Report
		want string // nothing for a report that is right
	}{
		{"a quiet machine", allowed{}, report.Report{SubmitMax: 498, MaxSilence: 1041}, ""},
		{"a submit that hangs", allowed{}, report.Report{SubmitMax: 10001}, "a submit took 10001ms"},
		{"a stream that hangs", allowed{}, report.Report{MaxSilence: 10001}, "no event for 10001ms"},
		{"a reload", allowed{}, report.Report{Reloads: 1}, "again 1 times"},
		{"an error", allowed{}, report.Report{Errors: 1}, "1 calls"},
		{"a turn that failed", allowed{}, report.Report{Failed: []string{lost}}, "a turn failed"},
		{"no runner for a while", allowed{silence: fromZero}, report.Report{MaxSilence: 14344}, ""},
		{"a downtime", down, report.Report{SubmitMax: 6932, MaxSilence: 46022, Reloads: 3, Errors: 43, Failed: []string{lost}}, ""},
		{"calls while nobody is there", down, report.Report{Errors: 2, Failures: []report.Failure{{Text: "can't reach botcore: deadline_exceeded: context deadline exceeded"},
			{Text: "botcore can't reach its database right now"}}}, ""},
		{"a call that is refused in a downtime", down, report.Report{Errors: 1, Failures: []report.Failure{{Text: "permission_denied: no"}}}, "for another reason"},
		{"too many reloads", down, report.Report{Reloads: 4}, "again 4 times"},
		{"a submit that hangs in a downtime", down, report.Report{SubmitMax: 30001}, "a submit took"},
		{"another failure after many", down, report.Report{Failed: append(slices.Repeat([]string{lost}, 30), "steady turn t is failed: boom")}, "boom"},
	} {
		got := strings.Join(c.a.beyond(c.rep), "; ")
		if c.want == "" && got != "" || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, and not %q", c.what, got, c.want)
		}
	}
}
