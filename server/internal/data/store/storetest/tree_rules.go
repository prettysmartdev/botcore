package storetest

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// relative is a parent with one child, and all that decides what the parent gets
// when the child's turn ends or the child is deleted.
type relative struct {
	// canPark is about the turn that spawned the child. parked says that the parent
	// has a parked turn: that one if it can park, or else the one after it.
	canPark, parked bool
	// second says that the child's first turn has ended, and it is about the next.
	second, orphaned bool
}

// told is what a parent got.
type told struct {
	ready  bool // the thread
	resume bool // its parked turn goes on
	signal bool // child_done, for the turn that spawned the child
	report bool // a turn with the child's result, behind all others
}

// The rules of what a parent hears of its child, with every combination of what
// they depend on.
func testTreeRules(t *suite) {
	both := []bool{false, true}
	for _, does := range []string{"end", "delete", "delete tree"} {
		for _, canPark := range both {
			for _, parked := range both {
				for _, second := range both {
					for _, orphaned := range both {
						r := relative{canPark, parked, second, orphaned}
						t.Run(fmt.Sprintf("%s/%+v", does, r), func(tt *testing.T) {
							s := *t
							s.T = tt
							s.childGoes(does, r)
						})
					}
				}
			}
		}
	}

	// A root has nobody to tell.
	l, turn := t.running("lonely", "w1")
	t.fencedTree(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.NotifyParent(t.ctx, turn))
	})
	t.equal(t.turns(l.Thread), 1)
	t.ok(t.s.Delete(t.ctx, l.Thread, false))
	var n int
	t.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE tenant = 'lonely'`)
	t.equal(n, 0)

	// A client may have used the key of the result. The child ends all the same,
	// or is deleted, and there is no second turn with the key.
	for _, remove := range both {
		l, _, ids := t.bareParent("c")
		t.send(l.Thread, store.Submission{Key: model.ChildKeyPrefix + ids[0]})
		if remove {
			t.ok(t.s.Delete(t.ctx, ids[0], false))
		} else {
			t.endChild(ids[0], model.TurnDone, `1`, "")
			t.equal(t.peek(ids[0]).Head, "")
		}
		t.equal(t.turns(l.Thread), 2)
	}
}

// childGoes makes the parent and the child, ends the child's turn or deletes the
// child, and looks at what the parent got.
func (t *suite) childGoes(does string, r relative) {
	t.Helper()
	parent := t.thread("acme")
	caps := bare
	if r.canPark {
		caps = full
	}
	spawner := t.send(parent, store.Submission{Key: "spawner"}).Turn.ID
	l := t.claim(parent, "w1", long)
	start := func(turn string, caps model.Capabilities) {
		t.fenced(l, func(f store.Fenced) {
			_, err := f.StartTurn(t.ctx, turn, "v1", caps)
			t.ok(err)
		})
	}
	start(spawner, caps)
	child := t.spawn(l, spawner, "c").ID
	keys, parker := []string{"spawner"}, spawner
	if r.parked {
		if !r.canPark {
			t.end(l, spawner, model.TurnDone)
			parker = t.send(parent, store.Submission{Key: "parker"}).Turn.ID
			keys = append(keys, "parker")
			start(parker, full)
		}
		t.fenced(l, func(f store.Fenced) {
			t.ok(f.ParkTurn(t.ctx, parker))
			t.ok(f.Release(t.ctx, false))
		})
	}
	t.send(parent, store.Submission{Key: "queued"})
	keys = append(keys, "queued")

	if r.second {
		cl := t.claim(child, "w2", long)
		t.end(cl, t.head(cl).ID, model.TurnDone) // and the parent doesn't hear of it
		t.submit(child)
		t.release(cl, true)
	}
	if r.orphaned {
		t.db.Exec(t, `UPDATE threads SET orphaned = true WHERE id = $1`, child)
	}
	t.db.Exec(t, `UPDATE threads SET ready_at = NULL WHERE id = $1`, parent)
	childTurn := t.peek(child).Head

	result := model.ChildResult{ThreadID: child, Status: model.TurnFailed, Result: json.RawMessage(`7`), Error: "it broke"}
	if does == "end" {
		t.endChild(child, result.Status, string(result.Result), result.Error)
	} else {
		t.ok(t.s.Delete(t.ctx, child, does == "delete tree"))
		result = model.ChildResult{ThreadID: child, Status: model.TurnCancelled, Error: "the thread was deleted"}
	}

	want := told{resume: r.canPark || r.parked, signal: r.canPark && does == "end",
		report: !r.canPark && !r.second && !r.orphaned}
	// A turn that is queued behind a parked one doesn't make the thread ready.
	want.ready = want.resume || want.report
	want.resume = want.resume && r.parked // else no turn waits for it

	var got told
	var signals int
	t.db.Row(t, []any{&got.ready}, `SELECT ready_at IS NOT NULL FROM threads WHERE id = $1`, parent)
	t.db.Row(t, []any{&got.resume}, `SELECT resume FROM turns WHERE id = $1`, parker)
	t.db.Row(t, []any{&signals}, `SELECT count(*) FROM signals WHERE thread_id = $1`, parent)
	got.signal = signals > 0
	got.report = t.turns(parent) > len(keys)
	t.equal(got, want)

	if got.signal {
		about := make([]string, 5)
		t.db.Row(t, []any{&about[0], &about[1], &about[2], &about[3], &about[4]}, `SELECT turn_id, kind, key,
			payload ->> 'thread_id', payload ->> 'turn_id' FROM signals WHERE thread_id = $1`, parent)
		t.equal(signals, 1)
		t.equal(about, []string{spawner, "child_done", "c", child, childTurn})
	}
	if got.report {
		keys = append(keys, model.ChildKeyPrefix+child)
	}
	t.equal(t.turns(parent), len(keys))
	var last string
	for i, want := range keys {
		var key string
		t.db.Row(t, []any{&last, &key}, `SELECT id, key FROM turns WHERE thread_id = $1 AND n = $2`, parent, i+1)
		t.equal(key, want)
	}
	if got.report {
		if r.parked {
			l = t.claim(parent, "w1", long)
		}
		t.equal(t.childTurn(t.turn(l, last), child), result)
	}
}
