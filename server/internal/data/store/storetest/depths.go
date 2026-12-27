package storetest

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// depths are read, and in an order that can be compared.
func (t *suite) depths(most int) store.Depths {
	t.Helper()
	d, err := t.s.Depths(t.ctx, most)
	t.ok(err)
	slices.SortFunc(d.Unfinished, func(a, b store.TenantTurns) int {
		return cmp.Or(cmp.Compare(a.Tenant, b.Tenant), cmp.Compare(a.Status, b.Status))
	})
	slices.SortFunc(d.Ready, func(a, b store.TenantWait) int { return cmp.Compare(a.Tenant, b.Tenant) })
	return d
}

// about says that something has waited for this long, on a machine that may be slow.
func (t *suite) about(got, want time.Duration) {
	t.Helper()
	if got < want || got > want+time.Minute {
		t.Errorf("it has waited for %v; want %v and little more", got, want)
	}
}

func testDepths(t *suite) {
	d := t.depths(10)
	t.equal([]int{len(d.Unfinished), len(d.Ready)}, []int{0, 0})
	t.equal([]store.Backlog{d.Inbox, d.Outbox}, []store.Backlog{{}, {}})
	generation, err := t.s.RaiseGeneration(t.ctx)
	t.ok(err)

	l, turn := t.running("acme", "w1") // that one waits for no runner
	t.submit(l.Thread)
	waits := t.thread("acme")
	t.submit(waits)
	t.submit(t.thread("umbrella"))
	done, last := t.running("gone", "w1")
	t.end(done, last, model.TurnDone)
	t.release(done, false)
	t.db.Exec(t, `UPDATE threads SET ready_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-time.Hour)), waits)

	d = t.depths(10)
	t.equal(d.Generation, generation)
	t.equal(d.Unfinished, []store.TenantTurns{{Tenant: "acme", Status: model.TurnQueued, Turns: 2},
		{Tenant: "acme", Status: model.TurnRunning, Turns: 1}, {Tenant: "umbrella", Status: model.TurnQueued, Turns: 1}})
	t.equal(len(d.Ready), 2)
	t.equal([]string{d.Ready[0].Tenant, d.Ready[1].Tenant}, []string{"acme", "umbrella"})
	t.about(d.Ready[0].Waited, time.Hour)
	t.about(d.Ready[1].Waited, 0)

	// One that is ready only later waits for nothing yet.
	t.db.Exec(t, `UPDATE threads SET ready_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(time.Hour)), waits)
	t.equal(len(t.depths(10).Ready), 1)

	// Rows that are decided don't wait in the inbox.
	t.row(waits, 1, "", model.SubmitQueue, store.OriginApp)
	t.row(waits, 2, "", model.SubmitQueue, store.OriginApp)
	t.equal(t.depths(10).Inbox.Rows, 2)
	t.db.Exec(t, `UPDATE inbox SET created_at = $1`, t.db.Time(time.Now().Add(-time.Hour)))
	t.about(t.depths(10).Inbox.Oldest, time.Hour)
	t.move(waits)
	t.equal(t.depths(10).Inbox, store.Backlog{})

	// A job counts until it is accepted, also while somebody has it.
	t.store(l, turn, model.OutboxJob{Queue: "mail"}, model.OutboxJob{Queue: "log"})
	t.db.Exec(t, `UPDATE outbox SET created_at = $1`, t.db.Time(time.Now().Add(-time.Hour)))
	jobs := t.takeOutbox(long, 1, "mail")
	d = t.depths(10)
	t.equal(d.Outbox.Rows, 2)
	t.about(d.Outbox.Oldest, time.Hour)
	t.ok(t.s.OutboxDone(t.ctx, jobs[0]))
	t.equal(t.depths(10).Outbox.Rows, 1)
}

// The tenants with the most turns, and those that wait longest, keep their names.
func testDepthsOfManyTenants(t *suite) {
	for i := range 5 {
		thread := t.thread(fmt.Sprintf("t%d", i))
		for range i + 1 {
			t.submit(thread)
		}
		t.db.Exec(t, `UPDATE threads SET ready_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-time.Duration(i+1)*time.Hour)), thread)
	}
	d := t.depths(2)
	t.equal(d.Unfinished, []store.TenantTurns{{Tenant: "", Status: model.TurnQueued, Turns: 6},
		{Tenant: "t3", Status: model.TurnQueued, Turns: 4}, {Tenant: "t4", Status: model.TurnQueued, Turns: 5}})
	t.equal(len(d.Ready), 3)
	for i, want := range []store.TenantWait{{Tenant: "", Waited: 3 * time.Hour}, {Tenant: "t3", Waited: 4 * time.Hour}, {Tenant: "t4", Waited: 5 * time.Hour}} {
		t.equal(d.Ready[i].Tenant, want.Tenant)
		t.about(d.Ready[i].Waited, want.Waited)
	}
	d = t.depths(0)
	t.equal(d.Unfinished, []store.TenantTurns{{Status: model.TurnQueued, Turns: 15}})
	t.equal(len(d.Ready), 1)
	t.about(d.Ready[0].Waited, 5*time.Hour)
}

// Every runtime that a token or a connected runner names has its load, also if there
// is none. A client can make up others, so those have no name.
func testDepthsOfRuntimes(t *suite) {
	load := func() map[string]store.RuntimeLoad {
		out := map[string]store.RuntimeLoad{}
		for _, l := range t.depths(0).Runtimes {
			if _, twice := out[l.Runtime]; twice {
				t.Errorf("%q is there twice", l.Runtime)
			}
			out[l.Runtime] = l
		}
		return out
	}
	t.equal(len(load()), 0)
	token := func(id string, runtimes ...string) {
		t.Helper()
		_, err := t.s.CreateToken(t.ctx, model.Token{ID: id, Kind: model.TokenRunner, Name: id, Hash: id, Serves: model.Serves{Runtimes: runtimes, Tenants: []string{"acme"}}})
		t.ok(err)
	}
	token("one", "busy", "bored")
	token("two", "bored", "gone")
	token("old", "revoked")
	_, err := t.s.RevokeToken(t.ctx, "old")
	t.ok(err)
	t.ok(t.s.PutRunners(t.ctx, []store.RunnerSeen{
		{ConnectedRunner: model.ConnectedRunner{Owner: "w", Conn: "1", Runtimes: []model.OfferedRuntime{{Name: "busy"}, {Name: "offered"}}}},
		{ConnectedRunner: model.ConnectedRunner{Owner: "dead", Conn: "2", Runtimes: []model.OfferedRuntime{{Name: "left"}}}}}))
	t.db.Exec(t, `UPDATE runners SET seen_at = $1 WHERE owner = 'dead'`, t.db.Time(time.Now().Add(-time.Hour)))
	t.equal(load(), map[string]store.RuntimeLoad{"busy": {Runtime: "busy"}, "bored": {Runtime: "bored"}, "gone": {Runtime: "gone"}, "offered": {Runtime: "offered"}})

	runs := func(thread, runtime string) {
		t.db.Exec(t, `UPDATE threads SET runtime = $1 WHERE id = $2`, runtime, thread)
	}
	ready := func(runtime string, since time.Duration) {
		thread := t.thread("acme")
		t.submit(thread)
		t.submit(thread) // the same slot does both
		runs(thread, runtime)
		t.db.Exec(t, `UPDATE threads SET ready_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-since)), thread)
	}
	ready("busy", time.Hour)
	ready("busy", 2*time.Hour)
	ready("busy", -time.Hour) // later
	ready("made-up", 3*time.Hour)
	ready("made-up-too", time.Hour)
	ready("revoked", time.Hour)
	running, _ := t.running("acme", "w1")
	runs(running.Thread, "busy")
	lost, _ := t.running("acme", "w2")
	runs(lost.Thread, "gone")
	t.db.Exec(t, `UPDATE threads SET lease_until = $1, ready_at = $2 WHERE id = $3`, t.db.Time(time.Now().Add(-time.Hour)), t.db.Time(time.Now().Add(-9*time.Hour)), lost.Thread)

	got := load()
	for name, want := range map[string]store.RuntimeLoad{
		"busy": {Ready: 2, Oldest: 2 * time.Hour, Running: 1}, "bored": {}, "offered": {},
		"gone": {Ready: 1, Oldest: time.Hour}, "": {Ready: 3, Oldest: 3 * time.Hour}} {
		t.equal([]int{got[name].Ready, got[name].Running}, []int{want.Ready, want.Running})
		t.about(got[name].Oldest, want.Oldest)
	}
	t.equal(len(got), 5)

	// Too many have no name, and those that only a runner names come last.
	many := make([]string, store.DepthsRuntimes)
	for i := range many {
		many[i] = fmt.Sprintf("a%03d", i)
	}
	token("many", many...)
	got = load()
	t.equal(len(got), store.DepthsRuntimes+1)
	t.equal([]int{got[""].Ready, got[""].Running}, []int{6, 1})
	if _, named := got["offered"]; named {
		t.Error("a runtime without a token has taken the place of one with a token")
	}
}

// A turn that lost its runner waits since its lease ran out, and not since it was
// submitted.
func testDepthsOfWhatIsLost(t *suite) {
	l, _ := t.running("acme", "w1")
	t.db.Exec(t, `UPDATE threads SET ready_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-10*time.Hour)), l.Thread)
	t.equal(len(t.depths(10).Ready), 0)
	t.db.Exec(t, `UPDATE threads SET lease_until = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-time.Hour)), l.Thread)
	d := t.depths(10)
	t.equal(len(d.Ready), 1)
	t.about(d.Ready[0].Waited, time.Hour)
}

func testDepthsOfTheFeed(t *suite) {
	d := t.depths(10)
	if !t.concurrent() {
		t.equal(d.FeedHeld == nil, true) // no transaction holds up another one's events
		return
	}
	t.equal(*d.FeedHeld, time.Duration(0))
	l, _ := t.running("acme", "w1")
	t.fenced(l, func(store.Fenced) {
		time.Sleep(20 * time.Millisecond)
		if held := *t.depths(10).FeedHeld; held < 20*time.Millisecond || held > time.Minute {
			t.Errorf("the transaction is %v old; want 20ms and little more", held)
		}
	})
	// Others don't count.
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		t.ok(dbtest.ExecTx(t.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, l.Thread))
		t.equal(*t.depths(10).FeedHeld, time.Duration(0))
		return nil
	}))
}

// changes are those of one transaction.
func (t *suite) changes(l model.Lease, fn func(store.Fenced)) (c store.Committed) {
	t.Helper()
	t.fencedTree(l, func(f store.Fenced) {
		t.equal(f.Changes(), store.Committed{})
		fn(f)
		c = f.Changes()
	})
	return c
}

func testChanges(t *suite) {
	// A turn that ends says how long it ran, and input that came too late for it is a
	// turn of its own.
	l, turn := t.running("acme", "w1")
	for range 2 {
		t.equal(t.send(l.Thread, store.Submission{Mode: model.SubmitSteer}).Steered, true)
	}
	t.db.Exec(t, `UPDATE turns SET started_at = $1 WHERE id = $2`, t.db.Time(time.Now().Add(-time.Hour)), turn)
	c := t.changes(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, turn))
	})
	t.equal([]int{c.Steered, c.Results, len(c.Turns)}, []int{2, 0, 1})
	t.equal([]any{c.Turns[0].Turn, c.Turns[0].Status, c.Turns[0].Ran}, []any{turn, model.TurnDone, true})
	t.about(c.Turns[0].Took, time.Hour)

	// One that never started has no such time.
	thread := t.thread("acme")
	queued := t.submit(thread)
	other := t.claim(thread, "w1", long)
	c = t.changes(other, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, queued, model.TurnCancelled, nil, "")) })
	t.equal(len(c.Turns), 1)
	t.equal([]any{c.Turns[0].Turn, c.Turns[0].Ran, c.Turns[0].Took}, []any{queued, false, time.Duration(0)})

	// A child's result is a turn of a parent that can't park, and for others none.
	_, _, children := t.bareParent("a")
	child := t.claim(children[0], "w2", long)
	head := t.head(child)
	c = t.changes(child, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnFailed, nil, "it broke"))
		t.ok(f.NotifyParent(t.ctx, head.ID))
	})
	t.equal(c.Results, 1)

	l, turn = t.running("acme", "w3")
	child = t.claim(t.spawn(l, turn, "a").ID, "w2", long)
	head = t.head(child)
	c = t.changes(child, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
		t.ok(f.NotifyParent(t.ctx, head.ID))
	})
	t.equal(c.Results, 0)
}
