package storetest

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// listTurns reads a list to its end, a page of the given sizes at a time, and joins the
// steps of a turn that took more than one.
func (t *suite) listTurns(thread string, limit, steps int) (out []model.TurnSummary) {
	t.Helper()
	for after := (&store.TurnPlace{}); after != nil; {
		page, err := t.s.ListTurns(t.ctx, thread, *after, limit, steps)
		t.ok(err)
		if len(page.Turns) > limit {
			t.Fatalf("%d turns on a page of %d", len(page.Turns), limit)
		}
		for _, one := range page.Turns {
			whole := one.TurnSummary
			for {
				if n := len(one.Steps); n > steps || one.More != nil && n != steps {
					t.Fatalf("%d steps in a part of %d, and more at %v", n, steps, one.More)
				}
				if one.More == nil {
					break
				}
				rest, err := t.s.ListTurns(t.ctx, thread, *one.More, limit, steps)
				t.ok(err)
				if len(rest.Turns) != 1 || rest.Turns[0].ID != whole.ID || rest.Next != nil || len(rest.Turns[0].Steps) == 0 {
					t.Fatalf("the rest of the turn %s is %+v", whole.ID, rest)
				}
				one = rest.Turns[0]
				whole.Steps = append(whole.Steps, one.Steps...)
			}
			out = append(out, whole)
		}
		after = page.Next
	}
	return out
}

// What a list says of a turn and its steps follows them through their lives.
func testListTurns(t *suite) {
	th := t.thread("acme")
	t.equal(len(t.listTurns(th, 10, 10)), 0)
	first, second := t.submit(th), t.submit(th)
	is := func(what string, want ...model.TurnSummary) {
		t.Helper()
		got := t.listTurns(th, 10, 10)
		if len(got) != len(want) {
			t.Fatalf("%s: %d turns; want %d", what, len(got), len(want))
		}
		for i := range got {
			g, w := &got[i], want[i]
			if g.CreatedAt.IsZero() || g.StartedAt.IsZero() != (w.RuntimeVersion == "") || g.EndedAt.IsZero() == w.Status.Ended() ||
				!g.StartedAt.IsZero() && g.StartedAt.Before(g.CreatedAt) || !g.EndedAt.IsZero() && g.EndedAt.Before(g.StartedAt) {
				t.Errorf("%s: the times of %+v", what, *g)
			}
			g.CreatedAt, g.StartedAt, g.EndedAt, g.N = time.Time{}, time.Time{}, time.Time{}, 0
			for j := range g.Steps {
				if g.Steps[j].BeganAt.IsZero() {
					t.Errorf("%s: the step %s has no time", what, g.Steps[j].Key)
				}
				g.Steps[j].BeganAt = time.Time{}
			}
			if fmt.Sprintf("%+v", *g) != fmt.Sprintf("%+v", w) {
				t.Errorf("%s:\n got %+v\nwant %+v", what, *g, w)
			}
		}
	}
	one, two := model.TurnSummary{ID: first, Status: model.TurnQueued}, model.TurnSummary{ID: second, Status: model.TurnQueued}
	is("both wait", two, one)

	l := t.claim(th, "w1", long)
	t.start(l, first)
	one.Status, one.Attempts, one.RuntimeVersion = model.TurnRunning, 1, "v1"
	is("one runs", two, one)

	put := func(steps ...model.Step) {
		t.Helper()
		t.fenced(l, func(f store.Fenced) {
			for _, s := range steps {
				s.TurnID = first
				t.ok(f.PutStep(t.ctx, s))
			}
		})
	}
	put(model.Step{Key: "a", Kind: model.KindStep, Effect: model.EffectPure, State: model.StepDone, Attempts: 1, Value: json.RawMessage(`"secret"`)},
		model.Step{Key: "b", Kind: model.KindStep, Effect: model.EffectIdempotent, State: model.StepFailed, Attempts: 3, Error: "secret"},
		model.Step{Key: "c", Kind: model.KindStep, Effect: model.EffectOnce, State: model.StepUnknown, Attempts: 1},
		model.Step{Key: "d", Kind: model.KindStep, Effect: model.EffectOnce, State: model.StepBegun, Attempts: 1},
		model.Step{Key: "e", Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 2},
		model.Step{Key: "f", Kind: model.KindAsk, State: model.StepBegun, Attempts: 1})
	one.QuestionOpen = true
	one.Steps = []model.StepSummary{
		{Key: "a", Effect: model.EffectPure, Status: model.StepIsDone, Attempts: 1},
		{Key: "b", Effect: model.EffectIdempotent, Status: model.StepIsFailed, Attempts: 3},
		{Key: "c", Effect: model.EffectOnce, Status: model.StepIsUnknown, Attempts: 1},
		{Key: "d", Effect: model.EffectOnce, Status: model.StepIsRunning, Attempts: 1},
		{Key: "e", Effect: model.EffectPure, Status: model.StepIsRunning, Attempts: 2},
		{Key: "f", Status: model.StepIsRunning, Attempts: 1},
	}
	is("its steps", two, one)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		t.ok(f.Release(t.ctx, false))
	})
	one.Status, one.Attempts = model.TurnParked, 0 // parking begins the count again
	is("parked", two, one)
	refused, _, err := t.s.Answer(t.ctx, th, first, "f", json.RawMessage(`1`))
	t.ok(err)
	t.equal(refused, model.AnswerRefusal(""))
	one.QuestionOpen = false
	is("answered", two, one)

	l = t.claim(th, "w2", long)
	t.start(l, first)
	one.Status, one.Attempts = model.TurnRunning, 1
	is("again", two, one)
	put(model.Step{Key: "g", Kind: model.KindAsk, State: model.StepBegun, Attempts: 1})
	t.end(l, first, model.TurnCancelled)
	// What had no outcome gets none any more, and no question is open.
	one.Status = model.TurnCancelled
	one.Steps[3].Status, one.Steps[4].Status, one.Steps[5].Status = model.StepIsUnknown, model.StepIsUnfinished, model.StepIsUnfinished
	one.Steps = append(one.Steps, model.StepSummary{Key: "g", Status: model.StepIsUnfinished, Attempts: 1})
	is("ended", two, one)

	_, _, err = t.s.Events(t.ctx, unknownID, 0, 1)
	for _, id := range []string{unknownID, "x", ""} {
		_, got := t.s.ListTurns(t.ctx, id, store.TurnPlace{}, 10, 10)
		t.is(got, model.ErrNotFound)
		if id == unknownID && got.Error() != err.Error() {
			t.Errorf("a thread that isn't there: %v; its events: %v", got, err)
		}
	}
	t.ok(t.s.Delete(t.ctx, th, false))
	_, err = t.s.ListTurns(t.ctx, th, store.TurnPlace{}, 10, 10)
	t.is(err, model.ErrNotFound)
}

// Pages of any size give every turn and every step once, and nothing of another
// thread, also if turns are added meanwhile.
func testListTurnsPages(t *suite) {
	th, other := t.thread("acme"), t.thread("acme")
	otherTurn := t.submit(other)
	var ids []string
	steps := map[string][]string{}
	for range 5 {
		ids = append(ids, t.submit(th))
	}
	l := t.claim(th, "w", long)
	for i, id := range ids[:4] {
		t.start(l, id)
		t.fenced(l, func(f store.Fenced) {
			// Keys whose order depends on the database.
			for _, key := range []string{"b", "B", "a/1", "a/10", "a 2", "é", "\"", "_", "日本"}[:i*3] {
				t.ok(f.PutStep(t.ctx, model.Step{TurnID: id, Key: key, Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 1}))
				steps[id] = append(steps[id], key)
			}
		})
		t.end(l, id, model.TurnDone)
	}
	newest := slices.Clone(ids)
	slices.Reverse(newest)
	order := map[string][]string{} // the database's own
	for _, limit := range []int{1, 2, 5, 100} {
		for _, some := range []int{1, 2, 3, 100} {
			var got []string
			for _, one := range t.listTurns(th, limit, some) {
				got = append(got, one.ID)
				var keys []string
				for _, s := range one.Steps {
					keys = append(keys, s.Key)
				}
				if order[one.ID] == nil {
					order[one.ID] = slices.Clone(keys)
				}
				if !slices.Equal(keys, order[one.ID]) {
					t.Errorf("by %d and %d: the steps come as %q, and came as %q", limit, some, keys, order[one.ID])
				}
				slices.Sort(keys)
				want := slices.Sorted(slices.Values(steps[one.ID]))
				if !slices.Equal(keys, want) {
					t.Errorf("by %d and %d: the turn has the steps %q; want %q", limit, some, keys, want)
				}
			}
			t.equal(got, newest)
		}
	}
	page, err := t.s.ListTurns(t.ctx, th, store.TurnPlace{}, 2, 1)
	t.ok(err)
	t.submit(th)
	next, err := t.s.ListTurns(t.ctx, th, *page.Next, 2, 1)
	t.ok(err)
	t.equal([]string{next.Turns[0].ID, next.Turns[1].ID}, newest[2:4])
	// A place that nobody gave out leads nowhere else.
	for _, at := range []store.TurnPlace{{N: 1}, {N: 99, Step: "a"}, {N: -5}} {
		page, err := t.s.ListTurns(t.ctx, th, at, 10, 10)
		t.ok(err)
		if len(page.Turns) != 0 || page.Next != nil {
			t.Errorf("%+v leads to %+v", at, page)
		}
	}
	if got := t.listTurns(other, 10, 10); len(got) != 1 || got[0].ID != otherTurn {
		t.Errorf("the other thread has %+v", got)
	}
}

// A page with long keys ends before it gets too large, and what is left comes on
// other pages.
func testListTurnsLongKeys(t *suite) {
	const turns, steps, long = 5, 120, 2600
	th := t.thread("acme")
	var ids []string
	for range turns {
		ids = append(ids, t.submit(th))
	}
	l := t.claim(th, "w", time.Minute)
	want := map[string]int{}
	for _, id := range ids {
		t.start(l, id)
		t.fenced(l, func(f store.Fenced) {
			for i := range steps {
				key := fmt.Sprintf("%04d", i) + strings.Repeat("<", long-4)
				t.ok(f.PutStep(t.ctx, model.Step{TurnID: id, Key: key, Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 1}))
				want[id+key]++
			}
		})
		t.end(l, id, model.TurnDone)
	}
	got, pages, cut := map[string]int{}, 0, false
	take := func(page store.TurnPage) {
		size := 0
		for _, one := range page.Turns {
			for _, s := range one.Steps {
				size += len(s.Key)
				got[one.ID+s.Key]++
			}
		}
		pages++
		if cut = cut || page.Next != nil; size > store.KeyBytes || pages > 100 {
			t.Fatalf("page %d has %d bytes of keys", pages, size)
		}
	}
	for after := (&store.TurnPlace{}); after != nil; {
		page, err := t.s.ListTurns(t.ctx, th, *after, 100, 100)
		t.ok(err)
		take(page)
		for _, one := range page.Turns {
			for more := one.More; more != nil; {
				rest, err := t.s.ListTurns(t.ctx, th, *more, 100, 100)
				t.ok(err)
				take(rest)
				more = rest.Turns[0].More
			}
		}
		after = page.Next
	}
	if !cut || !maps.Equal(got, want) {
		t.Errorf("%d pages have %d of %d steps, and it was %v that the turns took several", pages, len(got), len(want), cut)
	}
}
