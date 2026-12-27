package main

import (
	"strconv"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// The report has every turn that failed, because the suite judges each.
func TestReportHasAllFailures(t *testing.T) {
	l := &load{turns: map[core.TurnID]*turn{}}
	for i := range 50 {
		l.turns[core.TurnID(strconv.Itoa(i))] = &turn{status: "failed", why: "boom"}
	}
	if n := len(l.report().Failed); n != 50 {
		t.Errorf("the report has %d of 50 turns that failed", n)
	}
}

// The silence is that of every reader, and not of the first one.
func TestSilenceOfEachReader(t *testing.T) {
	l := &load{busy: true, turns: map[core.TurnID]*turn{}, noted: map[core.ThreadID]int64{}}
	for range 2 {
		l.readers = append(l.readers, &reader{l: l, logs: map[core.ThreadID]*logged{}, lastly: time.Now()})
	}
	l.readers[1].lastly = time.Now().Add(-time.Minute)
	for _, r := range l.readers {
		r.add(core.Event{Thread: "a", Seq: 1})
	}
	if ms := l.report().MaxSilence; ms < 60000 || ms > 70000 {
		t.Errorf("the longest silence is %dms, and one reader had no event for a minute", ms)
	}
}
