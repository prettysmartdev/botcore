package conformance

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// waitingIDs are the submits to the thread that are not decided yet.
func (w *world) waitingIDs(th *thread) (ids []string) {
	w.t.Helper()
	for _, row := range w.d.query(w.ctx, "CAST(id AS text) FROM inbox", "thread_id", th.id, "AND decided_at IS NULL ORDER BY seq") {
		ids = append(ids, row[0])
	}
	return ids
}

func (w *world) waiting(th *thread) int { w.t.Helper(); return len(w.waitingIDs(th)) }

// submitting has the client submit, and gives its answer later. An empty key is
// none.
func (c *client) submitting(th *thread, key string) <-chan returned {
	answer := make(chan returned, 1)
	go func() { answer <- c.ask(nil, "submit", op{"thread": th.id, "text": "[]", "key": key}) }()
	return answer
}

// A tenant has only so many unfinished turns over all its threads. What is
// refused leaves nothing, and the same call works once there is room again.
func TestConformanceTenantBusy(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_MAX_TENANT_TURNS=2"}})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		tenant := "tenant-" + s.name
		thread := func(name string) *thread { // which nobody runs
			return w.create(name, &botcorev1.CreateThreadRequest{Scope: []string{tenant, name},
				Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: w.runtime("script")}})
		}
		one, two, three := thread("one"), thread("two"), thread("three")
		first := read[submitted](t, c.do("submit", op{"thread": one.id, "text": "[]"}))
		c.do("submit", op{"thread": two.id, "text": "[]", "key": "k"})
		third := op{"thread": three.id, "text": "[]", "key": "k"}
		if got := c.ask(nil, "submit", third); got.Error == nil || *got.Error != (failure{Code: "busy", Retryable: true}) {
			t.Errorf("a submit for a full tenant gave %s, want busy, which can be tried again", encode(got))
		}
		login := &grant{Scope: []string{tenant}, Verbs: []string{"write"}}
		if got, _ := c.request(login, "POST", "/threads/"+three.id+"/submit", "application/json", `{"text":"[]"}`); got != "429 busy" {
			t.Errorf("a browser's submit for a full tenant: %s, want 429 busy", got)
		}
		// What was there before is no new turn, however full the tenant is.
		same(t, "a repeated submit", c.do("submit", op{"thread": two.id, "text": "[]", "key": "k"}), submitted{Turn: w.turns(two)[0][0]})
		if n := len(w.turns(three)) + w.waiting(three); n != 0 {
			t.Errorf("%d submits are left of those that were refused", n)
		}
		c.do("cancel", op{"turn": first.Turn})
		one.end(first.Turn, "cancelled")
		// botcore can take a moment to see that there is room.
		var got returned
		w.until("room for the third thread", func() bool {
			got = c.ask(nil, "submit", third)
			return got.outcome() != "busy"
		})
		if got.Error != nil {
			t.Fatalf("a submit once there is room: %s", got.outcome())
		}
		if turns := w.turns(three); len(turns) != 1 || turns[0][0] != read[submitted](t, got.OK).Turn {
			t.Errorf("the turns of the third thread are %v, want the one of the answer %s", turns, got.OK)
		}
	})
}

// A submit whose thread is locked for a moment waits, and its caller sees nothing
// of that.
func TestConformanceSubmitWaits(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		unlock := d.lock(t, th)
		answer := c.submitting(th, "k")
		w.until("the submit to wait", func() bool { return w.waiting(th) == 1 })
		time.Sleep(1500 * time.Millisecond) // for so long the thread is locked
		unlock()
		got := <-answer
		if got.Error != nil {
			t.Fatalf("the submit failed with the code %q", got.Error.Code)
		}
		if turns := w.turns(th); len(turns) != 1 || turns[0][0] != read[submitted](t, got.OK).Turn {
			t.Errorf("the turns are %v, want the one of the answer %s", turns, got.OK)
		}
	})
}

// Without a key, nothing is tried again. So the one try has to last for as long as
// botcore waits, and not only for as long as one of several tries does.
func TestConformanceSubmitWaitsWithoutAKey(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		unlock := d.lock(t, th)
		answer := c.submitting(th, "")
		w.until("the submit to wait", func() bool { return w.waiting(th) == 1 })
		first := w.waitingIDs(th)
		time.Sleep(4 * time.Second) // for so long the thread is locked
		if got := w.waitingIDs(th); !slices.Equal(got, first) {
			t.Errorf("%v waits, want still %v", got, first)
		}
		unlock()
		got := <-answer
		if got.Error != nil {
			t.Fatalf("the submit failed with %+v", *got.Error)
		}
		if turns := w.turns(th); len(turns) != 1 || turns[0][0] != read[submitted](t, got.OK).Turn {
			t.Errorf("the turns are %v, want the one of the answer %s", turns, got.OK)
		}
	})
}

// A submit with a key goes on when its first try has run out of time, and its
// caller sees nothing of that. What was submitted meanwhile comes first.
func TestConformanceSubmitTriedAgain(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		unlock := d.lock(t, th)
		answer := c.submitting(th, "k")
		w.until("the first try to wait", func() bool { return w.waiting(th) == 1 })
		first := w.waitingIDs(th)[0]
		other := make(chan string, 1) // the suite's own, which is one try
		go func() {
			res, err := w.api.Submit(w.ctx, connect.NewRequest(&botcorev1.SubmitRequest{ThreadId: th.id, Input: user("[]")}))
			if err != nil {
				w.complain("the submit of the suite: %v", err)
				other <- ""
				return
			}
			other <- res.Msg.GetTurnId()
		}()
		w.until("the second try to wait behind the other submit", func() bool {
			ids := w.waitingIDs(th)
			return len(ids) == 2 && !slices.Contains(ids, first)
		})
		unlock()
		got := <-answer
		if got.Error != nil {
			t.Fatalf("the submit failed with %+v", *got.Error)
		}
		want := []string{<-other, read[submitted](t, got.OK).Turn}
		var turns []string
		for _, turn := range w.turns(th) {
			turns = append(turns, turn[0])
		}
		if !slices.Equal(turns, want) || w.waiting(th) != 0 {
			t.Errorf("the turns are %v, and %d submits wait; want %v and none", turns, w.waiting(th), want)
		}
	})
}

// While botcore is unavailable, a submit with a key is sent again, with the same
// key. If botcore is busy, the caller has to know at once.
func TestConformanceSubmitRepeats(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		submit := op{"thread": th.id, "text": "[]", "key": "k"}
		c.relay.fail(coded(connect.CodeResourceExhausted, botcorev1.ErrorCode_ERROR_CODE_BUSY), 2)
		if got := c.ask(nil, "submit", submit); got.Error == nil || *got.Error != (failure{Code: "busy", Retryable: true}) {
			t.Errorf("a submit while botcore is busy gave %s, want busy", encode(got))
		}
		if n := c.relay.left(); n != 1 {
			t.Errorf("a submit while botcore is busy was sent %d times, want once", 2-n)
		}
		c.relay.fail(coded(connect.CodeUnavailable, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE), 2)
		got := read[submitted](t, c.do("submit", submit))
		if n := c.relay.left(); n != 0 || !got.Created {
			t.Errorf("a submit while botcore was unavailable twice gave %+v, with %d failures to come", got, n)
		}
		turns := d.query(w.ctx, "CAST(id AS text), key FROM turns", "thread_id", th.id, "")
		if len(turns) != 1 || turns[0][0] != got.Turn || turns[0][1] != "k" {
			t.Errorf("the turns and their keys are %v, want %s with the key k", turns, got.Turn)
		}
	})
}

// A submit whose thread stays locked for longer than the client tries is
// unavailable, and leaves nothing that becomes a turn later. The same call then
// makes one turn.
func TestConformanceSubmitUnavailable(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		unlock := d.lock(t, th)
		if got := <-c.submitting(th, "k"); got.Error == nil || *got.Error != (failure{Code: "unavailable", Retryable: true}) {
			t.Errorf("a submit to a locked thread gave %s, want unavailable from botcore", encode(got))
		}
		if n := len(w.turns(th)) + w.waiting(th); n != 0 {
			t.Errorf("%d submits are left of the one that was unavailable", n)
		}
		unlock()
		again := read[submitted](t, c.do("submit", op{"thread": th.id, "text": "[]", "key": "k"}))
		if turns := w.turns(th); len(turns) != 1 || turns[0][0] != again.Turn || !again.Created {
			t.Errorf("the turns are %v, want one, which %+v made", turns, again)
		}
	})
}

// A submit that waits when botcore stops doesn't hold the stop up, and the same
// call makes one turn afterwards.
func TestConformanceSubmitAtTheStop(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th, other, once := w.thread("root", "script"), w.thread("other", "script"), w.thread("once", "script")
		unlock, unlockOther, unlockOnce := d.lock(t, th), d.lock(t, other), d.lock(t, once)
		answer, tried := c.submitting(th, "k"), c.submitting(once, "")
		plain := make(chan error, 1) // once, and without the shorter limit of an SDK
		go func() {
			_, err := w.api.Submit(w.ctx, connect.NewRequest(&botcorev1.SubmitRequest{ThreadId: other.id, Input: user("[]")}))
			plain <- err
		}()
		w.until("the submits to wait", func() bool { return w.waiting(th) == 1 && w.waiting(other) == 1 && w.waiting(once) == 1 })
		d.process().stop(t)
		if code := codeOf(<-plain); code != botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE {
			t.Errorf("the submit without an SDK got %v, want unavailable", code)
		}
		// The SDK has the same answer of botcore, and not a connection that broke.
		if got := <-tried; got.Error == nil || *got.Error != (failure{Code: "unavailable", Retryable: true}) {
			t.Errorf("the SDK's submit without a key gave %s, want unavailable from botcore", encode(got))
		}
		if n := w.waiting(th) + w.waiting(other) + w.waiting(once); n != 0 {
			t.Errorf("%d submits are left in the inbox of a botcore that has stopped", n)
		}
		if log, err := os.ReadFile(filepath.Join(d.dir, "botcore.log")); err != nil || strings.Contains(string(log), "were cut off") {
			t.Errorf("a submit that waited held the stop up (%v)", err)
		}
		d.start()
		unlock()
		unlockOther()
		unlockOnce()
		// The SDK repeats it by itself, unless the start took too long.
		got := <-answer
		if got.Error != nil {
			if !got.Error.Retryable || got.Error.Code != "unavailable" && !got.Error.Unreachable {
				t.Errorf("the SDK's submit with a key gave %s, want an error that can pass", encode(got))
			}
			got = c.ask(nil, "submit", op{"thread": th.id, "text": "[]", "key": "k"})
		}
		if turns := w.turns(th); got.Error != nil || len(turns) != 1 || turns[0][0] != read[submitted](t, got.OK).Turn {
			t.Errorf("the turns are %v, want the one of the answer %s", turns, encode(got))
		}
		if n := len(w.turns(other)) + len(w.turns(once)); n != 0 {
			t.Errorf("submits that were unavailable became %d turns", n)
		}
	})
}

// The limit on children is one of those that still have work. A turn can spawn any
// number one after the other, but only so many at once.
func TestConformanceManyChildren(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_TREE_CHILDREN=2"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		many, wide := w.thread("many", "script"), w.thread("wide", "script")
		var ops []op
		for _, key := range []string{"a", "b", "c", "d", "e"} {
			ops = append(ops, spawn(key, op{"op": "result", "value": key}), op{"op": "join", "keys": []string{key}, "as": key})
		}
		same(t, "the results of five children in turn", many.end(many.run(ops...), "done").Result, op{
			"a": []op{{"result": "a"}}, "b": []op{{"result": "b"}}, "c": []op{{"result": "c"}}, "d": []op{{"result": "d"}}, "e": []op{{"result": "e"}}})

		// This turn doesn't park. After that it would run again, and spawn the third
		// once the others had finished.
		third := spawn("three")
		third["as"], third["catch"] = "three", true
		result := read[map[string]any](t, wide.end(wide.run(spawn("one", hold("go")), spawn("two", hold("go")), third), "done").Result)
		same(t, "the third child at once", encode(result["three"]), op{"error": "limit_exceeded"})
		w.open("go")
	})
}

// A turn that was offered to a runner and is not accepted yet can't be steered:
// input for it is a turn of its own.
func TestConformanceSteerOffered(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		offered := make(chan struct{})
		w.start(s, "a", options{net: network{lose: func(point string) bool {
			if point == "before AcceptTurn root (turn 1, #1)" {
				close(offered)
				select {
				case <-w.gate("accept"):
				case <-w.ctx.Done():
				}
			}
			return false
		}}})
		th := w.thread("root", "script")
		first := th.run(op{"op": "steer", "key": "steer", "as": "steer"})
		select {
		case <-offered:
		case <-w.ctx.Done():
			t.Fatal("the turn was not offered")
		}
		res := th.steer("[]")
		if res.GetSteered() || !res.GetCreated() || res.GetTurnId() == first {
			t.Errorf("a steer for a turn that is only offered gave %v, want a turn of its own", res)
		}
		w.open("accept")
		same(t, "the result of the first turn", th.end(first, "done").Result, op{"steer": []string{}})
		th.end(res.GetTurnId(), "done")
	})
}

// A cancel of a thread ends its running turn and all that waits behind it, each
// once.
func TestConformanceCancelBacklog(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		turns := []string{th.run(hold("never"))}
		w.awaitRun(turns[0], "never", 1)
		for range 20 {
			turns = append(turns, th.run(work("never")))
		}
		must(call(w.ctx, w.api.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_ThreadId{ThreadId: th.id}}))(t)
		th.await("", "turn.ended", len(turns))
		for _, turn := range turns {
			th.end(turn, "cancelled")
		}
		// The thread takes new input as before.
		th.end(th.run(work("next")), "done")
	})
}
