package storetest

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// held lists what Ready gives when only these runners are connected.
func (t *suite) held(runners ...string) []driver.Wake {
	t.Helper()
	w, err := t.s.Ready(t.ctx, nil, runners, 100, 100)
	t.ok(err)
	return w
}

func (t *suite) peek(thread string) store.Peeked {
	t.Helper()
	p, err := t.s.Peek(t.ctx, thread)
	t.ok(err)
	return p
}

func (t *suite) renew(l model.Lease) model.LeaseState {
	t.Helper()
	states, err := t.s.Renew(t.ctx, []model.Lease{l}, long)
	t.ok(err)
	return states[0]
}

func (t *suite) end(l model.Lease, turn string, status model.TurnStatus) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, turn, status, nil, "")) })
}

func (t *suite) head(l model.Lease) (head *model.Turn) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) {
		var err error
		head, err = f.HeadTurn(t.ctx)
		t.ok(err)
	})
	return head
}

// idle is a thread that the owner holds with no turn.
func (t *suite) idle(owner string) model.Lease {
	t.Helper()
	l, turn := t.running("acme", owner)
	t.end(l, turn, model.TurnDone)
	t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, false)) })
	return l
}

func testHold(t *suite) {
	l := t.idle("w1")
	count := func(want int) {
		t.Helper()
		n, err := t.s.Held(t.ctx, "w1")
		t.ok(err)
		t.equal(n, want)
	}
	count(1) // an idle thread uses a slot
	t.equal(t.peek(l.Thread), store.Peeked{Tenant: "acme", Runtime: "r1", Owned: true, Owner: "w1", Epoch: 1, Idle: true})
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread})
	t.equal(len(t.held("w1")), 0)

	// Work makes it ready for its owner and for nobody else.
	turn := t.submit(l.Thread)
	t.notClaimable(l.Thread)
	t.equal(t.isReady(l.Thread, "r1"), false)
	t.equal(len(t.held("w2")), 0)
	t.equal(t.held("w2", "w1"), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}})
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, Waiting: true})
	t.start(l, turn)
	t.equal(t.peek(l.Thread).Idle, false)
	t.equal(len(t.held("w1")), 0)
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, RunningTurn: turn})

	// A cancel is work too, and KeepIdle clears it.
	t.end(l, turn, model.TurnDone)
	t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, false)) })
	turn = t.submit(l.Thread)
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: turn})
	t.ok(err)
	t.equal(t.held("w1"), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}})
	t.end(l, turn, model.TurnCancelled)
	t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, false)) })
	t.equal(t.peek(l.Thread).Settle, false)
	t.equal(len(t.held("w1")), 0)

	// Release ends the hold.
	t.release(l, false)
	count(0)
	t.equal(t.peek(l.Thread), store.Peeked{Tenant: "acme", Runtime: "r1", Epoch: 1})
	t.notClaimable(l.Thread)
}

// A turn waits for the runner that has the thread, claimed for it or idle, to
// accept it.
func testOffered(t *suite) {
	idle := func(l model.Lease) (idle bool) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			var err error
			idle, err = f.Idle(t.ctx)
			t.ok(err)
		})
		return idle
	}
	// Between turns.
	l := t.idle("w1")
	turn := t.submit(l.Thread)
	keep := func() { t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, true)) }) }
	keep()
	t.equal(idle(l), true)
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, Waiting: true})
	t.equal(t.held("w1"), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}})
	p := t.peek(l.Thread)
	t.equal([]any{p.Head, p.Accepted, p.Idle, p.Ready}, []any{turn, false, true, true})

	// It has waited since it was offered first, however often it is offered. For
	// longer than a lease, nobody waits for it.
	t.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, l.Thread, t.db.Time(time.Now().Add(-2*long)))
	keep()
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, Waiting: true, NotRenewed: true})
	t.start(l, turn)
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, RunningTurn: turn})
	p = t.peek(l.Thread)
	t.equal([]any{p.Head, p.Accepted, idle(l)}, []any{turn, true, false})
	t.end(l, turn, model.TurnDone)
	next := t.submit(l.Thread)
	keep() // the time counts from now
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, Waiting: true})

	// After a claim, a heartbeat doesn't extend the lease, and accepting does.
	t.release(l, true)
	l = t.claim(l.Thread, "w2", short)
	t.equal(idle(l), false)
	t.expired(l.Thread)
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, NotRenewed: true})
	p = t.peek(l.Thread)
	t.equal([]any{p.Head, p.Accepted, p.LeaseExpired}, []any{next, false, true})
	t.fenced(l, func(f store.Fenced) { t.ok(f.Extend(t.ctx, long)) })
	t.equal(t.peek(l.Thread).LeaseExpired, false)
	t.notClaimable(l.Thread)

	// A turn that lost its runner is not accepted by the next one's claim.
	t.start(l, next)
	t.release(l, true)
	l = t.claim(l.Thread, "w3", long)
	p = t.peek(l.Thread)
	t.equal([]any{p.Head, p.Accepted, p.RuntimeVersion}, []any{next, false, "v1"})
	t.equal(t.renew(l), model.LeaseState{Thread: l.Thread, NotRenewed: true})
}

// HeldBy says for many owners at once what Held says for each.
func testHeldBy(t *suite) {
	t.idle("w1")
	t.running("acme", "w1")
	t.running("other", "w2")
	// The leases of the others run out. That frees the slot of an idle thread and
	// of a turn that wasn't accepted, and not of one that was: its owner may still
	// store the end.
	idle := t.idle("w3")
	working, turn := t.running("acme", "w4")
	offered := t.thread("acme")
	t.submit(offered)
	t.claim(offered, "w5", short)
	t.running("acme", "not asked for")
	_, err := t.s.Renew(t.ctx, []model.Lease{idle, working}, short)
	t.ok(err)
	t.expired(idle.Thread, working.Thread, offered)
	owners := []string{"w1", "w2", "w3", "w4", "w5", "w6"}
	got, err := t.s.HeldBy(t.ctx, owners)
	t.ok(err)
	t.equal(got, map[string]int{"w1": 2, "w2": 1, "w4": 1})
	for _, o := range owners {
		n, err := t.s.Held(t.ctx, o)
		t.ok(err)
		t.equal(got[o], n)
	}
	got, err = t.s.HeldBy(t.ctx, nil)
	t.ok(err)
	t.equal(len(got), 0)

	// It ends with the turn, or when somebody else claims the thread.
	other := t.claim(working.Thread, "w6", long)
	t.start(other, turn)
	got, err = t.s.HeldBy(t.ctx, owners)
	t.ok(err)
	t.equal(got, map[string]int{"w1": 2, "w2": 1, "w6": 1})
}

// The owner of an idle thread dies. Nothing happens until there is work, and
// then anybody can have the thread.
func testIdleOwnerDies(t *suite) {
	l := t.idle("w1")
	_, err := t.s.Renew(t.ctx, []model.Lease{l}, short)
	t.ok(err)
	t.expired(l.Thread)
	t.notClaimable(l.Thread)
	t.equal(t.isReady(l.Thread, "r1"), false)

	turn := t.submit(l.Thread)
	t.equal(t.held("w1"), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}}) // for the engine, not the owner
	t.equal(t.isReady(l.Thread), true)
	next := t.claim(l.Thread, "w2", long)
	t.equal(t.peek(l.Thread).Idle, false)
	t.equal(t.head(next).ID, turn)
	t.equal(t.renew(l).Lost, true)
	// Its late refs are refused.
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		return f.SaveRefs(t.ctx, map[string]string{"a": "late"})
	}), model.ErrLeaseLost)
}

func testSteer(t *suite) {
	l, turn := t.running("acme", "w1")
	say := func(text string) []model.Message { return []model.Message{{Role: "user", Text: text}} }
	steer := func(text, key string) store.Submission {
		return store.Submission{Input: say(text), Key: key, Mode: model.SubmitSteer}
	}
	for _, in := range []store.Submission{steer("a", "ka"), steer("b", "")} {
		sent := t.send(l.Thread, in)
		t.equal([]any{sent.Turn.ID, sent.Created, sent.Steered}, []any{turn, true, true})
	}
	// The key counts for both ways to submit.
	for _, in := range []store.Submission{steer("x", "ka"), {Key: "ka"}} {
		sent := t.send(l.Thread, in)
		t.equal([]any{sent.Turn.ID, sent.Created, sent.Steered}, []any{turn, false, true})
	}
	queued := t.send(l.Thread, store.Submission{Key: "kq"}).Turn.ID
	t.equal(t.send(l.Thread, steer("x", "kq")), store.Submitted{Turn: t.turn(l, queued)})
	// What waits for the turn counts against the limit.
	for _, in := range []store.Submission{{MaxQueued: 4}, {MaxQueued: 4, Mode: model.SubmitSteer}} {
		_, _, err := t.s.Submit(t.ctx, l.Thread, in)
		t.is(err, model.ErrBusy)
	}

	take := func(want ...model.Message) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			got, err := f.TakeSteer(t.ctx, turn)
			t.ok(err)
			if !slices.Equal(got, want) {
				t.Fatalf("took %v; want %v", got, want)
			}
		})
	}
	take(say("a")[0], say("b")[0])
	take()
	t.equal(t.send(l.Thread, steer("x", "ka")).Created, false) // used, and the key still counts

	// What nobody took becomes turns, behind the queue and in order.
	t.send(l.Thread, steer("c", "kc"))
	t.send(l.Thread, steer("d", ""))
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnFailed, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, turn))
		t.ok(f.RequeueSteer(t.ctx, turn)) // once is enough
	})
	var got []string
	for {
		head := t.head(l)
		if head == nil {
			break
		}
		if head.ID != queued {
			got = append(got, head.Key+":"+head.Input[0].Text)
		} else if len(got) > 0 {
			t.Fatal("the queued turn lost its place")
		}
		t.end(l, head.ID, model.TurnDone)
	}
	t.equal(got, []string{"kc:c", ":d"})
	sent := t.send(l.Thread, steer("x", "kc")) // found as the turn it became
	t.equal([]any{sent.Turn.Key, sent.Created, sent.Steered}, []any{"kc", false, false})
	t.equal(t.logEnd(l.Thread), int64(0))
}

// Where no running turn can be steered, the input is a turn like any other.
func testSteerQueues(t *suite) {
	in := store.Submission{Input: []model.Message{{Text: "x"}}, Mode: model.SubmitSteer}
	idle := t.idle("w1").Thread
	bareThread := t.thread("acme")
	turn := t.submit(bareThread)
	l := t.claim(bareThread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		_, err := f.StartTurn(t.ctx, turn, "v1", bare)
		t.ok(err)
	})
	for _, thread := range []string{t.thread("acme"), idle, bareThread, t.park("acme", "v1")} {
		sent := t.send(thread, in)
		t.equal([]any{sent.Created, sent.Steered, sent.Turn.Status}, []any{true, false, model.TurnQueued})
	}
}

// The cancel of a thread covers the steer input that is on its way.
func testSteerCancelled(t *suite) {
	for _, whole := range []bool{true, false} {
		l, turn := t.running("acme", "w1")
		t.send(l.Thread, store.Submission{Key: "k", Mode: model.SubmitSteer})
		target := model.CancelTarget{Turn: turn}
		if whole {
			target = model.CancelTarget{Thread: l.Thread}
		}
		_, err := t.s.Cancel(t.ctx, target)
		t.ok(err)
		t.fenced(l, func(f store.Fenced) {
			t.ok(f.EndTurn(t.ctx, turn, model.TurnCancelled, nil, ""))
			t.ok(f.RequeueSteer(t.ctx, turn))
		})
		head := t.head(l)
		t.equal([]any{head.Key, head.CancelRequested}, []any{"k", whole})
	}
}

// bareParent is a thread whose running turn can't park, with children.
func (t *suite) bareParent(keys ...string) (l model.Lease, turn string, children []string) {
	t.Helper()
	thread := t.thread("acme")
	turn = t.submit(thread)
	l = t.claim(thread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		_, err := f.StartTurn(t.ctx, turn, "v1", bare)
		t.ok(err)
	})
	for _, k := range keys {
		children = append(children, t.spawn(l, turn, k).ID)
	}
	return l, turn, children
}

// endChild ends the thread's head turn and tells the parent.
func (t *suite) endChild(thread string, status model.TurnStatus, result, errMsg string) {
	t.Helper()
	l := t.claim(thread, "w2", long)
	t.fencedTree(l, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, status, json.RawMessage(result), errMsg))
		t.ok(f.NotifyParent(t.ctx, head.ID))
		t.ok(f.Release(t.ctx, false))
	})
}

func (t *suite) childTurn(turn model.Turn, child string) (r model.ChildResult) {
	t.Helper()
	t.equal(turn.Key, "child/"+child)
	t.equal([]any{len(turn.Input), turn.Input[0].Role}, []any{1, "child"})
	t.ok(json.Unmarshal([]byte(turn.Input[0].Text), &r))
	return r
}

func testChildTurn(t *suite) {
	q := t.listen()
	l, turn, ids := t.bareParent("a", "b")
	t.end(l, turn, model.TurnDone)
	t.fenced(l, func(f store.Fenced) { t.ok(f.KeepIdle(t.ctx, false)) })
	q.take()

	t.endChild(ids[0], model.TurnFailed, `{"n":1}`, "it broke")
	t.equal(q.take(), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}})
	t.equal(t.renew(l).Waiting, true)
	head := t.head(l)
	r := t.childTurn(*head, ids[0])
	t.equal([]any{r.ThreadID, r.Status, r.Error}, []any{ids[0], model.TurnFailed, "it broke"})
	t.sameJSON(r.Result, `{"n":1}`)
	t.end(l, head.ID, model.TurnDone)

	// Only the turn the spawn gave the child is its result. Another can end
	// before it, if it was cancelled in the queue.
	second := t.submit(ids[1])
	cl := t.claim(ids[1], "w2", long)
	t.end(cl, second, model.TurnCancelled)
	t.fencedTree(cl, func(f store.Fenced) { t.ok(f.NotifyParent(t.ctx, second)) })
	t.release(cl, true)
	t.equal(t.head(l), (*model.Turn)(nil))
	t.submit(ids[0])
	t.endChild(ids[0], model.TurnDone, `2`, "")
	t.equal(t.head(l), (*model.Turn)(nil))

	// A client that used the key doesn't break the child.
	t.send(l.Thread, store.Submission{Key: "child/" + ids[1]})
	t.endChild(ids[1], model.TurnDone, `3`, "")
	head = t.head(l)
	t.equal(len(head.Input), 0)
}

// A child that was cancelled with its parent's turn or tree has nobody to
// report to. One that was cancelled or deleted by itself does.
func testOrphans(t *suite) {
	left := func(l model.Lease, turn string) *model.Turn {
		t.Helper()
		t.end(l, turn, model.TurnDone)
		return t.head(l)
	}
	l, turn, ids := t.bareParent("a")
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
	t.endChild(ids[0], model.TurnCancelled, "", "cancelled")
	t.equal(left(l, turn), (*model.Turn)(nil))

	l, turn, ids = t.bareParent("a", "b")
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Tree: l.Thread})
	t.ok(err)
	t.endChild(ids[0], model.TurnCancelled, "", "cancelled")
	t.ok(t.s.Delete(t.ctx, ids[1], false))
	t.equal(left(l, turn), (*model.Turn)(nil))

	l, turn, ids = t.bareParent("a")
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Tree: ids[0]})
	t.ok(err)
	t.endChild(ids[0], model.TurnCancelled, "", "cancelled")
	t.equal(t.childTurn(*left(l, turn), ids[0]).Status, model.TurnCancelled)

	l, turn, ids = t.bareParent("a", "finished")
	t.endChild(ids[1], model.TurnDone, "1", "")
	for _, id := range ids {
		t.ok(t.s.Delete(t.ctx, id, false))
	}
	head := left(l, turn)
	t.equal(t.childTurn(*head, ids[1]).Status, model.TurnDone)
	t.end(l, head.ID, model.TurnDone)
	head = t.head(l)
	r := t.childTurn(*head, ids[0])
	t.equal([]any{r.Status, r.Error}, []any{model.TurnCancelled, "the thread was deleted"})
	t.end(l, head.ID, model.TurnDone)
	t.equal(t.head(l), (*model.Turn)(nil))
}

func (t *suite) bot(name, runtime string, refs map[string]string) model.Bot {
	t.Helper()
	b, created, err := t.s.PutBot(t.ctx, name, runtime, refs)
	t.ok(err)
	t.equal(created, true)
	return b
}

func testBots(t *suite) {
	one := t.bot("b", "r1", nil)
	t.equal([]any{one.Name, one.Version, one.Runtime, len(one.Refs)}, []any{"b", 1, "r1", 0})
	two := t.bot("b", "r1", map[string]string{"k": "v"})
	t.equal(two, model.Bot{Name: "b", Version: 2, Runtime: "r1", Refs: map[string]string{"k": "v"}})
	same, created, err := t.s.PutBot(t.ctx, "b", "r1", map[string]string{"k": "v"})
	t.ok(err)
	t.equal([]any{same, created}, []any{two, false})
	t.equal(t.bot("b", "r2", map[string]string{"k": "v"}).Version, 3)
	t.equal(t.bot("b", "r1", map[string]string{"k": "v"}).Version, 4) // only the newest counts
	t.equal(t.bot("other", "r1", nil).Version, 1)

	for version, want := range map[int]int{0: 4, 2: 2, 4: 4} {
		b, err := t.s.GetBot(t.ctx, "b", version)
		t.ok(err)
		t.equal(b.Version, want)
	}
	for name, version := range map[string]int{"b": 5, "nobody": 0, "other": -1} {
		_, err := t.s.GetBot(t.ctx, name, version)
		t.is(err, model.ErrNotFound)
	}
	for _, bad := range []model.Bot{{Runtime: "r1"}, {Name: "b"},
		{Name: "b", Runtime: "r1", Refs: map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}}} {
		_, _, err := t.s.PutBot(t.ctx, bad.Name, bad.Runtime, bad.Refs)
		t.is(err, model.ErrInvalid)
	}

	// The same bot from many callers at once is one version.
	var mu sync.Mutex
	stored := 0
	t.parallel(6, func(int) error {
		b, created, err := t.s.PutBot(t.ctx, "race", "r1", map[string]string{"k": "v"})
		mu.Lock()
		defer mu.Unlock()
		if created {
			stored++
		}
		if err == nil && b.Version != 1 {
			return errors.New("the same bot got a second version")
		}
		return err
	})
	t.equal(stored, 1)
}

func testSpawnBot(t *suite) {
	t.bot("helper", "r-old", nil)
	t.bot("helper", "r-new", map[string]string{"model": "m", "skills": "s"})
	l, turn := t.running("acme", "w1")
	var child model.Thread
	t.fenced(l, func(f store.Fenced) {
		var err error
		child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Bot: "helper", Refs: map[string]string{"model": "mine"}})
		t.ok(err)
		t.equal(child.Runtime, "r-new")
		for _, bad := range []store.NewChild{{Bot: "helper", Runtime: "r1"}, {}} {
			bad.Turn, bad.Key = turn, "b"
			_, err = f.Spawn(t.ctx, bad)
			t.is(err, model.ErrInvalid)
		}
		_, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "b", Bot: "nobody"})
		t.is(err, model.ErrNotFound)
	})
	t.bot("helper", "r-newest", nil) // the child keeps its version
	t.fenced(t.claim(child.ID, "w2", long), func(f store.Fenced) {
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(refs, map[string]model.Ref{"model": {Value: "mine"}, "skills": {Value: "s"}})
	})
}

// Only who has a deletion now can confirm it.
func testDeletionTakes(t *suite) {
	t.ok(t.s.Delete(t.ctx, t.thread("acme"), false))
	t.ok(t.s.Delete(t.ctx, t.thread("acme"), false))
	take := func(redelivery time.Duration) []model.Deletion {
		t.Helper()
		d, err := t.s.TakeDeletions(t.ctx, offers("r1"), redelivery, 10)
		t.ok(err)
		t.equal(len(d), 2)
		return d
	}
	left := func() (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM deletions`)
		return n
	}
	first := take(long)
	t.redeliver()
	second := take(long)
	by := &model.Serves{Runtimes: []string{"r1"}, Tenants: []string{"acme"}}
	for _, stale := range []string{first[0].Take, second[1].Take, "", "nonsense", "\x00"} {
		t.ok(t.s.DeletionDone(t.ctx, second[0].ID, stale, by))
		t.ok(t.s.DeletionDone(t.ctx, second[0].ID, stale, nil))
		t.equal(left(), 2)
	}
	for range 2 { // a repeat is no error
		t.ok(t.s.DeletionDone(t.ctx, second[0].ID, second[0].Take, by))
		t.equal(left(), 1)
	}
}

// A deletion that is sent again is left alone for longer each time, up to a limit.
func testDeletionBackoff(t *suite) {
	t.ok(t.s.Delete(t.ctx, t.thread("acme"), false))
	for i, times := range []int64{1, 2, 4, 8, 16, 32, 32, 32} {
		d, err := t.s.TakeDeletions(t.ctx, offers("r1"), time.Hour, 10)
		t.ok(err)
		t.equal(len(d), 1)
		until, due := time.Now().Add(time.Duration(times)*time.Hour), 0
		for _, off := range []time.Duration{-time.Minute, time.Minute} {
			t.db.Row(t, []any{&due}, `SELECT count(*) FROM deletions WHERE sent_until < $1`, t.db.Time(until.Add(off)))
			if (due == 1) != (off > 0) {
				t.Fatalf("sending %d: it isn't left alone for %d hours", i+1, times)
			}
		}
		t.db.Exec(t, `UPDATE deletions SET sent_until = $1`, t.db.Time(time.Now().Add(-time.Minute)))
	}
}

func testDeletions(t *suite) {
	take := func(redelivery time.Duration, limit int, runtimes ...string) []model.Deletion {
		t.Helper()
		d, err := t.s.TakeDeletions(t.ctx, offers(runtimes...), redelivery, limit)
		t.ok(err)
		return d
	}
	t.bot("helper", "r1", map[string]string{"model": "m", "skills": "s"})
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme", "eng"}, Bot: "helper"})
	t.ok(err)
	turn := t.submit(th.ID)
	l := t.claim(th.ID, "w1", long)
	t.start(l, turn)
	var child model.Thread
	t.fenced(l, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x"})
		t.ok(err)
		t.ok(f.SaveRefs(t.ctx, map[string]string{"model": "mine"}))
		child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Runtime: "r2"})
		t.ok(err)
	})
	t.is(t.s.Delete(t.ctx, th.ID, false), model.ErrHasChildren)
	t.equal(len(take(long, 10, "r1", "r2")), 0) // refused, so nothing is written

	t.release(l, true)
	t.ok(t.s.Delete(t.ctx, th.ID, true))
	t.equal(t.renew(l), model.LeaseState{Thread: th.ID, Lost: true})
	t.equal(len(take(long, 10, "r3")), 0)
	t.equal(len(take(long, 10)), 0)
	got := take(long, 10, "r1", "r3")
	t.equal(len(got), 1)
	t.equal(got[0], model.Deletion{ID: got[0].ID, Take: got[0].Take, Thread: th.ID, Runtime: "r1", Scope: th.Scope,
		Refs: map[string]model.Ref{"model": {Value: "mine", Seq: 1}, "skills": {Value: "s"}}})
	t.equal(len(take(long, 10, "r1")), 0) // on its way

	// Nobody confirmed it.
	t.redeliver()
	again := take(long, 10, "r1")
	t.equal(len(again), 1)
	if again[0].Take == "" || again[0].Take == got[0].Take {
		t.Errorf("taken as %q and again as %q; want two names", got[0].Take, again[0].Take)
	}
	got[0].Take = again[0].Take
	t.equal(again, got)
	left := take(long, 10, "r1", "r2")
	t.equal([]any{len(left), left[0].Thread, len(left[0].Refs)}, []any{1, child.ID, 0})
	t.ok(t.s.DeletionDone(t.ctx, left[0].ID, left[0].Take, nil))

	// Several instances share the work, oldest first.
	var want []string
	for range 12 {
		id := t.thread("acme")
		t.ok(t.s.Delete(t.ctx, id, false))
		want = append(want, id)
	}
	t.equal(take(long, 1, "r1")[0].Thread, want[0])
	var mu sync.Mutex
	taken := []string{want[0]}
	t.parallel(4, func(int) error {
		for range 12 {
			ds, err := t.s.TakeDeletions(t.ctx, offers("r1"), long, 1)
			if err != nil {
				return err
			}
			mu.Lock()
			for _, d := range ds {
				taken = append(taken, d.Thread)
			}
			mu.Unlock()
		}
		return nil
	})
	slices.Sort(taken)
	slices.Sort(want)
	t.equal(taken, want)
}

func testStepAge(t *suite) {
	l, turn := t.running("acme", "w1")
	step := model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}
	t.fenced(l, func(f store.Fenced) {
		_, err := f.StepAge(t.ctx, turn, "q")
		t.is(err, model.ErrNotFound)
		t.ok(f.PutStep(t.ctx, step))
	})
	time.Sleep(20 * time.Millisecond)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, step)) // the age is the first one's
		age, err := f.StepAge(t.ctx, turn, "q")
		t.ok(err)
		if age < 20*time.Millisecond || age > long {
			t.Fatalf("the step is %s old", age)
		}
	})

	// A question that was given up takes no answer.
	step.State = model.StepFailed
	t.fenced(l, func(f store.Fenced) { t.ok(f.PutStep(t.ctx, step)) })
	refused, _, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`1`))
	t.ok(err)
	t.equal(refused, model.AnswerExpired)
}

func testUnstartTurn(t *suite) {
	unstart := func(l model.Lease, turn string, want int) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			undone, err := f.UnstartTurn(t.ctx, turn, 5)
			t.ok(err)
			t.equal(undone, want)
		})
	}

	// The only attempt leaves no trace.
	l, turn := t.running("acme", "w1")
	unstart(l, turn, 1)
	got := t.turn(l, turn)
	t.equal([]any{got.Status, got.Attempts, got.RuntimeVersion, got.Epoch}, []any{model.TurnQueued, 0, "", int64(0)})
	unstart(l, turn, 0) // it is queued, so this changes nothing
	t.equal(t.turn(l, turn), got)

	// A second one leaves the first, which some version ran.
	t.start(l, turn)
	version := t.turn(l, turn).RuntimeVersion
	t.release(l, true)
	l = t.claim(l.Thread, "w2", long)
	unstart(l, turn, 0) // it was started under another lease
	t.equal(t.turn(l, turn).Status, model.TurnRunning)
	t.start(l, turn)
	unstart(l, turn, 2)
	got = t.turn(l, turn)
	t.equal([]any{got.Status, got.Attempts, got.RuntimeVersion}, []any{model.TurnQueued, 1, version})

	// A journal row, a turn of another thread, and ids of nothing.
	t.start(l, turn)
	other, _ := t.running("acme", "w1")
	unstart(other, turn, 0)
	unstart(l, "", 0)
	unstart(l, "nonsense", 0)
	unstart(l, "00000000-0000-0000-0000-000000000000", 0)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "k", Kind: model.KindStep, State: model.StepBegun}))
	})
	unstart(l, turn, 0)
	got = t.turn(l, turn)
	t.equal([]any{got.Status, got.Attempts}, []any{model.TurnRunning, 2})

	// However often it was undone, one that never began leaves no trace. After so many
	// times the start stands.
	l, turn = t.running("acme", "w1")
	for range 5 {
		unstart(l, turn, 1)
		got = t.turn(l, turn)
		t.equal([]any{got.Status, got.Attempts, got.RuntimeVersion}, []any{model.TurnQueued, 0, ""})
		t.start(l, turn)
	}
	unstart(l, turn, 0)
	got = t.turn(l, turn)
	t.equal([]any{got.Status, got.Attempts, got.Epoch}, []any{model.TurnRunning, 1, l.Epoch})

	// One that ran, and whose runner stopped before the first step, keeps when it first
	// started and on which version. The two ways to hand it back share the limit.
	l, turn = t.running("acme", "w1")
	version = t.turn(l, turn).RuntimeVersion
	first := t.listed(l, turn).StartedAt
	t.fenced(l, func(f store.Fenced) { t.ok(f.UncountTurn(t.ctx, turn, 5)) })
	for range 4 {
		t.release(l, true)
		l = t.claim(l.Thread, "w2", long)
		t.start(l, turn)
		unstart(l, turn, 1)
		got = t.turn(l, turn)
		t.equal([]any{got.Status, got.Attempts, got.RuntimeVersion}, []any{model.TurnQueued, 0, version})
		t.equal(t.listed(l, turn).StartedAt, first)
	}
	t.start(l, turn)
	unstart(l, turn, 0)
}

// listed is the turn as a list has it.
func (t *suite) listed(l model.Lease, turn string) model.TurnSummary {
	t.Helper()
	page, err := t.s.ListTurns(t.ctx, l.Thread, store.TurnPlace{}, 100, 0)
	t.ok(err)
	for _, e := range page.Turns {
		if e.ID == turn {
			return e.TurnSummary
		}
	}
	t.Fatalf("turn %s isn't in the list", turn)
	return model.TurnSummary{}
}

func testUncountTurn(t *suite) {
	uncount := func(l model.Lease, turn string) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) { t.ok(f.UncountTurn(t.ctx, turn, 3)) })
	}
	l, turn := t.running("acme", "w1")
	want := t.turn(l, turn)
	want.Attempts, want.Epoch = 0, 0
	uncount(l, turn)
	t.equal(t.turn(l, turn), want)
	uncount(l, turn) // it was handed back already
	t.equal(t.turn(l, turn), want)

	// Under the next lease it is another start.
	t.release(l, true)
	l = t.claim(l.Thread, "w2", long)
	t.start(l, turn)
	t.release(l, true)
	l = t.claim(l.Thread, "w3", long)
	uncount(l, turn) // which this one didn't make
	t.equal(t.turn(l, turn).Attempts, 1)

	t.start(l, turn)
	other, _ := t.running("acme", "w1")
	uncount(other, turn)
	for _, id := range []string{"", "nonsense", "00000000-0000-0000-0000-000000000000"} {
		uncount(l, id)
	}
	t.equal(t.turn(l, turn).Attempts, 2)
	t.end(l, turn, model.TurnDone)
	uncount(l, turn)
	t.equal(t.turn(l, turn).Attempts, 2)

	// After so many times, a start counts all the same, until the turn has parked.
	l, turn = t.running("acme", "w1")
	again := func(want int) {
		t.Helper()
		uncount(l, turn)
		t.equal(t.turn(l, turn).Attempts, want)
		t.release(l, true)
		l = t.claim(l.Thread, "w1", long)
		t.start(l, turn)
	}
	for _, want := range []int{0, 0, 0, 1, 2} {
		again(want)
	}
	t.fenced(l, func(f store.Fenced) { t.ok(f.ParkTurn(t.ctx, turn)) })
	t.start(l, turn)
	for _, want := range []int{0, 0, 0, 1} {
		again(want)
	}
}

// A runner that still has the thread's instance hears of the delete with a
// heartbeat, so nobody cleans up before its lease would have ended.
func testDeletionWaitsForTheLease(t *suite) {
	const lease = 300 * time.Millisecond
	thread := t.thread("acme")
	t.submit(thread)
	start := time.Now()
	t.claim(thread, "w1", lease)
	free := t.thread("acme")
	t.ok(t.s.Delete(t.ctx, thread, false))
	t.ok(t.s.Delete(t.ctx, free, false))
	seen := []string{}
	for len(seen) < 2 {
		ds, err := t.s.TakeDeletions(t.ctx, offers("r1"), long, 10)
		t.ok(err)
		for _, d := range ds {
			if d.Thread == thread && time.Since(start) < lease {
				t.Fatalf("the deletion came %s after a claim for %s", time.Since(start), lease)
			}
			seen = append(seen, d.Thread)
		}
		if time.Since(start) > time.Minute {
			t.Fatalf("only %v came", seen)
		}
		time.Sleep(short)
	}
}

// The id of steer input cancels that input and never the turn it went to.
func testCancelSteer(t *suite) {
	l, turn := t.running("acme", "w1")
	in := store.Submission{Input: []model.Message{{Role: "user", Text: "a"}}, Key: "a", Mode: model.SubmitSteer}
	a := t.submitIn(l.Thread, in, nil).Turn.ID
	repeat := "00000000-0000-4000-8000-00000000000b" // see testRepeatedSteer
	t.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		SELECT $1, thread_id, tenant, scope, key, input, mode, origin, created_at FROM inbox WHERE id = $2`, repeat, a)
	b := t.submitIn(l.Thread, store.Submission{Input: []model.Message{{Role: "user", Text: "b"}}, Mode: model.SubmitSteer}, nil).Turn.ID
	cancel := func(id string) error {
		t.Helper()
		running, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
		t.equal(len(running), 0)
		t.equal(t.turn(l, turn).CancelRequested, false)
		return err
	}
	take := func(want ...string) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			got, err := f.TakeSteer(t.ctx, turn)
			t.ok(err)
			var texts []string
			for _, m := range got {
				texts = append(texts, m.Text)
			}
			t.equal(texts, want)
		})
	}
	full := func(most int) {
		t.Helper()
		_, _, err := t.s.Submit(t.ctx, l.Thread, store.Submission{MaxQueued: most})
		t.is(err, model.ErrBusy)
	}

	t.move(l.Thread) // see testCancelInInbox for input that still waits there
	t.ok(cancel(a))
	t.ok(cancel(a))
	t.ok(cancel(repeat))
	full(2) // the running turn and b
	take("b")
	t.is(cancel(b), model.ErrInvalid) // too late
	full(1)

	// It ends as the turn that it would have become.
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, turn))
		left, err := f.CancelledTurns(t.ctx)
		t.ok(err)
		t.equal(len(left), 1)
		t.equal(left[0].ID, a)
	})
	t.is(cancel(b), model.ErrInvalid)
	t.ok(cancel(a)) // now its own turn
}

// A parked turn has a reason to go on once its answer is there or a child has
// ended or is gone. Input behind it and the cancel of that are none.
func testResume(t *suite) {
	l, turn := t.running("acme", "w1")
	first, second := t.spawn(l, turn, "a"), t.spawn(l, turn, "b")
	park := func() {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			t.ok(f.ParkTurn(t.ctx, turn))
			t.ok(f.Release(t.ctx, false))
		})
	}
	// why claims the thread, which must be ready, and starts the turn if it has
	// a reason.
	why := func(want bool) {
		t.Helper()
		l = t.claim(l.Thread, "w1", long)
		head := t.head(l)
		t.equal([]any{head.ID, head.Resume}, []any{turn, want})
		if want {
			t.start(l, turn)
		}
	}
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	park()

	behind := t.submit(l.Thread)
	t.notClaimable(l.Thread)
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: behind})
	t.ok(err)
	why(false)
	t.end(l, behind, model.TurnCancelled)
	t.release(l, false)

	_, _, err = t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`1`))
	t.ok(err)
	why(true)
	park()
	t.notClaimable(l.Thread) // the answer was that reason once

	t.endChild(first.ID, model.TurnDone, "", "")
	why(true)
	park()
	t.ok(t.s.Delete(t.ctx, second.ID, false))
	why(true)
}

// The mark for settling stays while the turn that runs is cancel-requested. But
// only its runner can end that one, so the thread is not listed for it.
func testSettled(t *suite) {
	l, turn := t.running("acme", "w1")
	queued := t.submit(l.Thread)
	cancel := func(id string) {
		t.Helper()
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
		t.ok(err)
	}
	settled := func(still bool) {
		t.Helper()
		p := t.peek(l.Thread)
		t.equal([]any{p.Settle, p.Epoch, p.Owner}, []any{true, l.Epoch, l.Owner})
		t.equal(len(t.held("w1")), 1)
		t.fenced(l, func(f store.Fenced) {
			t.ok(f.EndTurn(t.ctx, queued, model.TurnCancelled, nil, ""))
			t.ok(f.Settled(t.ctx))
		})
		t.equal([]any{t.peek(l.Thread).Settle, len(t.held("w1"))}, []any{still, 0})
	}
	cancel(queued)
	settled(false)
	queued = t.submit(l.Thread)
	cancel(queued)
	cancel(turn)
	settled(true)
}

// Everything that a parked turn has to wake for makes its thread ready by
// itself and gives the turn its reason. No wake is used here, only what is
// stored, so all of it also holds after a restart of every instance.
func testParkedTurnWakes(t *suite) {
	// parked is a thread with a parked turn and a child, which that turn or an
	// earlier one spawned. An earlier one failed or ended before.
	type parked struct{ thread, turn, child string }
	end := func(status model.TurnStatus) func(parked) {
		return func(p parked) { t.endChild(p.child, status, "", "") }
	}
	remove := func(tree bool) func(parked) {
		return func(p parked) { t.ok(t.s.Delete(t.ctx, p.child, tree)) }
	}
	cancel := func(target func(parked) model.CancelTarget) func(parked) {
		return func(p parked) {
			_, err := t.s.Cancel(t.ctx, target(p))
			t.ok(err)
		}
	}
	reasons := []struct {
		name   string
		cancel bool // the turn goes on only to end
		do     func(parked)
	}{
		{"answer", false, func(p parked) {
			refused, _, err := t.s.Answer(t.ctx, p.thread, p.turn, "q", json.RawMessage(`1`))
			t.ok(err)
			t.equal(refused, model.AnswerRefusal(""))
		}},
		{"child done", false, end(model.TurnDone)},
		{"child failed", false, end(model.TurnFailed)},
		{"child cancelled", false, func(p parked) {
			_, err := t.s.Cancel(t.ctx, model.CancelTarget{Thread: p.child})
			t.ok(err)
			end(model.TurnCancelled)(p)
		}},
		{"child deleted", false, remove(false)},
		{"child's tree deleted", false, remove(true)},
		{"turn cancelled", true, cancel(func(p parked) model.CancelTarget { return model.CancelTarget{Turn: p.turn} })},
		{"thread cancelled", true, cancel(func(p parked) model.CancelTarget { return model.CancelTarget{Thread: p.thread} })},
		{"tree cancelled", true, cancel(func(p parked) model.CancelTarget { return model.CancelTarget{Tree: p.thread} })},
	}
	spawners := []struct {
		name     string
		caps     model.Capabilities
		same     bool // the turn that parks is the spawner
		orphaned bool
	}{
		{"the same turn", full, true, false},
		{"an earlier turn", full, false, false},
		{"an earlier turn that can't park", bare, false, false},
		{"an earlier turn that can't park and failed", bare, false, true},
	}
	park := func(caps model.Capabilities, same, orphaned bool) parked {
		t.Helper()
		thread := t.thread("acme")
		turn := t.submit(thread)
		l := t.claim(thread, "w1", long)
		start := func(caps model.Capabilities) {
			t.Helper()
			t.fenced(l, func(f store.Fenced) {
				_, err := f.StartTurn(t.ctx, turn, "v1", caps)
				t.ok(err)
			})
		}
		start(caps)
		child := t.spawn(l, turn, "a").ID
		if orphaned {
			t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
		}
		if !same {
			t.end(l, turn, model.TurnDone)
			turn = t.submit(thread)
			start(full)
		}
		t.fenced(l, func(f store.Fenced) {
			t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
			t.ok(f.ParkTurn(t.ctx, turn))
			t.ok(f.Release(t.ctx, false))
		})
		return parked{thread, turn, child}
	}
	for _, s := range spawners {
		for _, r := range reasons {
			p := park(s.caps, s.same, s.orphaned)
			if t.isReady(p.thread, "r1") {
				t.Fatalf("child of %s: ready before anything happened", s.name)
			}
			r.do(p)
			// Twice, because whoever took it first is lost before it starts the turn.
			for range 2 {
				if !t.isReady(p.thread, "r1") {
					t.Fatalf("%s, child of %s: the thread is not ready", r.name, s.name)
				}
				head := t.head(t.claim(p.thread, "w2", long))
				got := []any{head.ID, head.Status, head.Resume, head.CancelRequested}
				if want := []any{p.turn, model.TurnParked, !r.cancel, r.cancel}; !reflect.DeepEqual(got, want) {
					t.Fatalf("%s, child of %s: the head turn is %v; want %v", r.name, s.name, got, want)
				}
				t.db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, p.thread, t.db.Time(time.Now().Add(-time.Hour)))
			}
		}
	}
}

// Two reasons that need more than one parked turn and its child: the end of a
// child's later turn, and the cancel of the children of a turn that ended.
func testParkedTurnWakesInATree(t *suite) {
	l, turn, ids := t.bareParent("a", "b")
	t.end(l, turn, model.TurnDone)
	t.endChild(ids[0], model.TurnDone, "", "")
	t.submit(ids[0])
	t.fenced(l, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx) // brings the first result
		t.ok(err)
		_, err = f.StartTurn(t.ctx, head.ID, "v1", full)
		t.ok(err)
		t.ok(f.ParkTurn(t.ctx, head.ID))
		t.ok(f.Release(t.ctx, false))
		turn = head.ID
	})
	t.equal(t.isReady(l.Thread, "r1"), false)
	t.endChild(ids[0], model.TurnDone, "", "")
	t.equal(t.isReady(l.Thread, "r1"), true)
	head := t.head(t.claim(l.Thread, "w1", long))
	t.equal([]any{head.ID, head.Resume}, []any{turn, true})

	l, turn = t.running("acme", "w1")
	child := t.spawn(l, turn, "a").ID
	cl := t.claim(child, "w2", long)
	parked := t.head(cl).ID
	t.start(cl, parked)
	t.fenced(cl, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, parked))
		t.ok(f.Release(t.ctx, false))
	})
	t.equal(t.isReady(child, "r1"), false)
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
	t.equal(t.isReady(child, "r1"), true)
	head = t.head(t.claim(child, "w2", long))
	t.equal([]any{head.ID, head.CancelRequested}, []any{parked, true})
}

// Whoever gives a thread up may not know of a cancel or an answer that came
// after its last look. So a release never puts such a thread to sleep.
func testReleaseKeepsWhatIsLeft(t *suite) {
	q := t.listen()
	release := func(l model.Lease, ready, settle bool) {
		t.Helper()
		q.take()
		t.release(l, false)
		p := t.peek(l.Thread)
		t.equal([]any{p.Owned, p.Ready, p.Settle, len(q.take()) == 1}, []any{false, ready, settle, ready})
		t.equal(t.isReady(l.Thread), settle) // needs no runner
	}
	cancel := func(turn string) {
		t.Helper()
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: turn})
		t.ok(err)
	}

	// Of a turn behind the one that parks.
	l, turn := t.running("acme", "w1")
	behind := t.submit(l.Thread)
	cancel(behind)
	t.fenced(l, func(f store.Fenced) { t.ok(f.ParkTurn(t.ctx, turn)) })
	release(l, true, true)
	// A claim clears the mark. If nothing is done under it, that comes back.
	l = t.claim(l.Thread, "w1", long)
	release(l, true, true)
	l = t.claim(l.Thread, "w1", long)
	t.end(l, behind, model.TurnCancelled)
	release(l, false, false)

	// A reason for the parked turn itself, which any release leaves.
	t.submit(l.Thread)
	t.db.Exec(t, `UPDATE turns SET resume = $2 WHERE id = $1`, turn, true)
	t.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, l.Thread, t.db.Time(time.Now().Add(-time.Hour)))
	release(t.claim(l.Thread, "w1", long), true, false)

	// Of the turn that runs, and of one in the queue of a thread that is given
	// back or was idle.
	l, turn = t.running("acme", "w1")
	cancel(turn)
	release(l, true, true)
	l = t.idle("w1")
	cancel(t.submit(l.Thread))
	release(l, true, true)
}

// treeSize fails unless the thread has this many live children, in a tree of this
// many live threads.
func (t *suite) treeSize(l model.Lease, liveChildren, liveThreads int) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) {
		children, threads, err := f.TreeSize(t.ctx)
		t.ok(err)
		t.equal([]int{children, threads}, []int{liveChildren, liveThreads})
	})
}

// Only threads with work that isn't finished count, so a thread can spawn for as
// long as it lives.
func testTreeSizeCountsLive(t *suite) {
	l, turn := t.running("acme", "w1")
	t.treeSize(l, 0, 1)
	a, b := t.spawn(l, turn, "a").ID, t.spawn(l, turn, "b").ID
	t.treeSize(l, 2, 3)
	t.endChild(a, model.TurnDone, "", "")
	t.treeSize(l, 1, 2)
	next := t.submit(a)
	t.submit(a) // one thread, however many turns
	t.treeSize(l, 2, 3)

	// What is parked isn't finished.
	bl := t.claim(b, "w3", long)
	first := t.head(bl).ID
	t.start(bl, first)
	grandchild := t.spawn(bl, first, "c").ID
	t.fenced(bl, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		t.ok(f.Release(t.ctx, true))
	})
	t.treeSize(l, 2, 4)

	// A thread that has finished doesn't hide those below it, and has the same
	// tree.
	bl = t.claim(b, "w3", long)
	t.end(bl, first, model.TurnDone)
	t.treeSize(l, 1, 3)
	t.treeSize(bl, 1, 3)
	t.treeSize(t.claim(grandchild, "w4", long), 0, 3)
	t.equal(t.head(t.claim(a, "w2", long)).ID, next)
	t.ok(t.s.Delete(t.ctx, a, false))
	t.treeSize(l, 0, 2)
}

// A turn that a runner was offered or has lost isn't finished.
func testOfferedAndLostCount(t *suite) {
	l, turn := t.running("acme", "w1")
	offered, lost := t.spawn(l, turn, "offered").ID, t.spawn(l, turn, "lost").ID
	t.claim(offered, "w2", long)
	t.treeSize(l, 2, 3)
	ll := t.claim(lost, "w3", long)
	t.start(ll, t.head(ll).ID)
	t.db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, lost, t.db.Time(time.Now().Add(-time.Hour)))
	t.treeSize(l, 2, 3)
	t.release(t.claim(lost, "w4", long), true)
	t.treeSize(l, 2, 3)
}

// A child tells its parent only in a transaction that has the parent. Any other
// would have to wait for it with the child locked.
func testNotifyNeedsTree(t *suite) {
	l, turn := t.running("acme", "w1")
	cl := t.claim(t.spawn(l, turn, "a").ID, "w2", long)
	head := t.head(cl).ID
	for _, tc := range []struct {
		l    model.Lease
		turn string
	}{{cl, head}, {l, turn}} { // a root has nobody to tell, and it is a mistake all the same
		notify := func(f store.Fenced) error { return f.NotifyParent(t.ctx, tc.turn) }
		if err := t.s.Fenced(t.ctx, tc.l, notify); err == nil || !strings.Contains(err.Error(), "FencedTree") {
			t.Fatalf("NotifyParent in Fenced: %v; want an error that names FencedTree", err)
		}
		t.ok(t.s.FencedTree(t.ctx, tc.l, notify))
	}
}
