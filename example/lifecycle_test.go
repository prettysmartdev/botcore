package example_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/testkit"
)

// Steer input reaches a running turn between its steps and is journaled: the
// runner that takes over gets the same messages at the same key. What came later
// goes to the next steer step, and what no step took becomes a turn.
func TestFailureSteerSurvivesACrash(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	steer := func(th core.ThreadID, text string) client.Submitted {
		t.Helper()
		return must(c.Submit(ctx, th, client.Input{Text: text, Key: text, Mode: client.Steer}))(t)
	}
	a := e.probeRunner("a", probeOptions{caps: allCaps})
	th, turns := newThread(ctx, t, c, "probe", "hold before; steer s1; hold after; steer s2; hold end")
	e.awaitCall(ctx, th, "hold", 1)
	for _, text := range []string{"left", "right"} {
		for i, created := range []bool{true, false} { // the second is a repeat
			if got := steer(th, text); !got.Steered || got.Turn != turns[0] || got.Created != created {
				t.Errorf("steer %q, call %d: %+v", text, i, got)
			}
		}
	}
	e.open("before")
	if got := e.awaitCall(ctx, th, "steered", 1); got.Detail != "s1: left, right" {
		t.Errorf("a got %q", got.Detail)
	}
	steer(th, "later")
	a.stop()

	e.probeRunner("b", probeOptions{caps: allCaps})
	if got := e.awaitCall(ctx, th, "steered", 2); got.Runner != "b" || got.Detail != "s1: left, right" {
		t.Errorf("%s got %q on the rerun", got.Runner, got.Detail)
	}
	e.open("after")
	if got := e.awaitCall(ctx, th, "steered", 3); got.Detail != "s2: later" {
		t.Errorf("the second steer step got %q", got.Detail)
	}
	if got := steer(th, "say untaken"); !got.Steered {
		t.Errorf("the last steer: %+v", got)
	}
	e.open("end")
	evs, _ := wantEnd(ctx, t, c, th, turns[0], "done")
	if n := len(ofType(evs, "turn.steered")); n != 2 {
		t.Errorf("%d turn.steered events, want one for each step that took input", n)
	}
	evs = waitType(ctx, t, c, th, "said")
	said := ofType(evs, "said")[0]
	if said.Turn == turns[0] || string(said.Data) != `"untaken"` {
		t.Errorf("the untaken input: %+v", said)
	}
	wantEnd(ctx, t, c, th, said.Turn, "done")

	// With no turn running, steer input is a turn like any other.
	if got := steer(th, "say idle"); got.Steered || !got.Created {
		t.Errorf("steer without a running turn: %+v", got)
	}
}

// A runtime that can't park can't join. Its turn ends, the children go on, and
// each result arrives as a turn with the role "child".
func TestChildResultsAsTurns(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: ""})
	th, turns := newThread(ctx, t, c, "probe", "spawn one probe hold g|say hi; spawn two probe hold g|nonsense; tryjoin")
	wantEnd(ctx, t, c, th, turns[0], "done")
	if refused := e.awaitCall(ctx, th, "refused", 1); !strings.Contains(refused.Detail, "park") {
		t.Errorf("Join was refused with %q", refused.Detail)
	}
	e.open("g")
	got := map[string]string{} // status by child
	for i := range 2 {
		call := e.awaitCall(ctx, th, "child", i+1)
		var r struct {
			ThreadID string `json:"thread_id"`
			Status   string `json:"status"`
			Error    string `json:"error"`
		}
		if err := json.Unmarshal([]byte(call.Detail), &r); err != nil {
			t.Fatalf("%q: %v", call.Detail, err)
		}
		if (r.Status == "failed") != strings.Contains(r.Error, "nonsense") {
			t.Errorf("child result %+v", r)
		}
		got[r.ThreadID] = r.Status
		wantEnd(ctx, t, c, th, call.Turn, "done")
	}
	var one, two, key string
	e.scan(ctx, `SELECT (SELECT CAST(id AS text) FROM threads WHERE parent_id = $1 AND spawn_key = 'one'),
		(SELECT CAST(id AS text) FROM threads WHERE parent_id = $1 AND spawn_key = 'two')`, []any{string(th)}, &one, &two)
	if len(got) != 2 || got[one] != "done" || got[two] != "failed" {
		t.Errorf("results %v, want %s done and %s failed", got, one, two)
	}
	e.scan(ctx, `SELECT string_agg(key, ' ' ORDER BY key) FROM turns WHERE thread_id = $1 AND key IS NOT NULL`, []any{string(th)}, &key)
	want := []string{"child/" + one, "child/" + two}
	slices.Sort(want)
	if key != strings.Join(want, " ") {
		t.Errorf("the turns have keys %q, want %q", key, want)
	}
}

// A question holds a runner that can't park until it is answered, cancelled or
// too old.
func TestHeldQuestion(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Minute, env: []string{"BOTCORE_ASK_HOLD_LIMIT=4s"}})
	ctx := testContext(t)
	c := e.client(0)
	e.probeRunner("a", probeOptions{caps: "", maxTurns: 6})

	answered, a := newThread(ctx, t, c, "probe", "ask q")
	cancelled, b := newThread(ctx, t, c, "probe", "ask q", "say next")
	waitType(ctx, t, c, answered, "question")
	waitType(ctx, t, c, cancelled, "question")
	if ok := must(c.Answer(ctx, answered, a[0], "q", "yes"))(t).Accepted; !ok {
		t.Error("the answer was not accepted")
	}
	if err := c.CancelTurn(ctx, b[0]); err != nil {
		t.Fatal(err)
	}
	evs, data := wantEnd(ctx, t, c, answered, a[0], "done")
	if string(data["result"]) != `"yes"` || len(ofType(evs, "turn.parked")) != 0 {
		t.Errorf("result %s, log %+v", data["result"], evs)
	}
	wantEnd(ctx, t, c, cancelled, b[0], "cancelled")
	wantEnd(ctx, t, c, cancelled, b[1], "done")

	old, o := newThread(ctx, t, c, "probe", "ask q")
	_, data = wantEnd(ctx, t, c, old, o[0], "failed")
	if !strings.Contains(string(data["error"]), "nobody answered") {
		t.Errorf("the question that is too old failed with %s", data["error"])
	}
	if got := must(c.Answer(ctx, old, o[0], "q", "late"))(t); got != (client.Answered{Refusal: client.RefusedExpired}) {
		t.Errorf("a late answer: %+v", got)
	}
	wantEnd(ctx, t, c, old, submit(ctx, t, c, old, "say next"), "done")
}

// A turn that loses its runner fails if the runtime can't replay. It isn't run
// again, and the thread goes on.
func TestFailureNoReplay(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	a := e.probeRunner("a", probeOptions{caps: "steer"})
	th, turns := newThread(ctx, t, c, "probe", "say one; hold g", "say two")
	e.awaitCall(ctx, th, "hold", 1)
	a.stop()
	e.open("g")
	e.probeRunner("b", probeOptions{caps: "steer"})

	_, data := wantEnd(ctx, t, c, th, turns[0], "failed")
	if !strings.Contains(string(data["error"]), "can't replay") {
		t.Errorf("the turn failed with %s", data["error"])
	}
	evs, _ := wantEnd(ctx, t, c, th, turns[1], "done")
	var ran []string
	for _, r := range callsOf(e.calls(th), "run") {
		ran = append(ran, r.Runner+" "+r.Detail)
	}
	if want := []string{"a say one; hold g", "b say two"}; !slices.Equal(ran, want) {
		t.Errorf("turns run: %q, want %q", ran, want)
	}
	if n := countStarts(evs, turns[0]); n != 1 {
		t.Errorf("the lost turn started %d times", n)
	}
}

// The runtime of a deleted thread is told, with the last refs, until it says that
// it has cleaned up. The runner has to let go of the thread first.
func TestDeletedReachesTheRuntime(t *testing.T) {
	// The lease is short, as botcore may let it run out before it tells anybody.
	e := newEnv(t, envOptions{leaseTTL: time.Second, env: []string{"BOTCORE_DELETION_REDELIVERY=1s"}})
	ctx := testContext(t)
	c := e.client(0)
	e.open("deleted-fails")
	e.probeRunner("a", probeOptions{caps: allCaps})
	if _, _, err := c.PutBot(ctx, client.NewBot{Name: "helper", Runtime: "probe", Refs: map[string]string{"box": "b1", "prompt": "p1"}}); err != nil {
		t.Fatal(err)
	}
	th := must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme", "eng"}, Bot: "helper"}))(t)
	wantEnd(ctx, t, c, th, submit(ctx, t, c, th, "ref box mine"), "done")
	e.awaitIdle(ctx, th, "a")
	if err := c.Delete(ctx, th); err != nil {
		t.Fatal(err)
	}

	e.awaitCall(ctx, th, "deleted", 1)
	pending := func() (n int) {
		e.scan(ctx, `SELECT count(*) FROM deletions`, nil, &n)
		return n
	}
	if n := pending(); n != 1 {
		t.Errorf("%d deletions wait after a failed clean-up, want 1", n)
	}
	if err := probe.Shut(e.dir, "deleted-fails"); err != nil {
		t.Fatal(err)
	}
	testkit.Until(ctx, t, "the clean-up to be confirmed", func() bool { return pending() == 0 })
	calls := e.calls(th)
	// Nothing is left that could cause another notice, and what is on its way comes
	// before the one of a thread that is deleted now.
	next, turns := newThread(ctx, t, c, "probe", "say one")
	wantEnd(ctx, t, c, next, turns[0], "done")
	if err := c.Delete(ctx, next); err != nil {
		t.Fatal(err)
	}
	e.awaitCall(ctx, next, "deleted", 1)
	if after := e.calls(th); len(after) != len(calls) {
		t.Errorf("the runtime was called again after the confirmation: %+v", after[len(calls):])
	}
	deleted := callsOf(calls, "deleted")
	if len(deleted) < 2 {
		t.Errorf("Deleted was called %d times, want again after it failed", len(deleted))
	}
	for _, d := range deleted {
		wantValues(t, "Deleted", d.Refs, map[string]string{"box": "mine", "prompt": "p1"})
		if d.Detail != "acme/eng" {
			t.Errorf("Deleted got scope %q", d.Detail)
		}
	}
	order := ""
	for _, call := range calls {
		order += call.What + " "
	}
	if !strings.HasPrefix(order, "open run close deleted deleted") {
		t.Errorf("the calls were %s, want no pause, and the instance closed first", order)
	}
}

// A turn that was interrupted, by a crash or by a question, goes on only where
// the runtime has the version that started it. Other turns run on any version.
func TestFailureTurnsResumeOnTheirVersion(t *testing.T) {
	e := newEnv(t, envOptions{leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	old := e.probeRunner("old", probeOptions{caps: allCaps, version: "v1"})
	crashed, a := newThread(ctx, t, c, "probe", "say one; hold g")
	parked, b := newThread(ctx, t, c, "probe", "ask q; say two")
	e.awaitCall(ctx, crashed, "hold", 1)
	waitType(ctx, t, c, parked, "turn.parked")
	old.stop()
	e.open("g")

	e.probeRunner("new", probeOptions{caps: allCaps, version: "v2"})
	if ok := must(c.Answer(ctx, parked, b[0], "q", 1))(t).Accepted; !ok {
		t.Error("the answer was not accepted")
	}
	time.Sleep(2 * time.Second) // the lease has run out by then, and nobody here can have the thread
	// The new version works through other threads and leaves these two alone. This
	// also shows that botcore has looked for work since then.
	for i := range 5 {
		th, turns := newThread(ctx, t, c, "probe", fmt.Sprintf("say %d", i))
		wantEnd(ctx, t, c, th, turns[0], "done")
	}
	if owner, _ := e.holding(ctx, crashed); owner == "" {
		t.Error("botcore took the lost turn from its runner for nobody")
	}
	for _, th := range []core.ThreadID{crashed, parked} {
		if n := len(callsOf(e.calls(th), "run")); n != 1 {
			t.Errorf("thread %s was run %d times before its version came back", th, n)
		}
	}

	e.probeRunner("old2", probeOptions{caps: allCaps, version: "v1"})
	wantEnd(ctx, t, c, crashed, a[0], "done")
	wantEnd(ctx, t, c, parked, b[0], "done")
	for _, th := range []core.ThreadID{crashed, parked} {
		for _, r := range callsOf(e.calls(th), "run") {
			if r.Runner == "new" {
				t.Errorf("thread %s was resumed on version v2", th)
			}
		}
	}
}
