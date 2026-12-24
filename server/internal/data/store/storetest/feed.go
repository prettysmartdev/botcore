package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// under makes a thread at a scope.
func (t *suite) under(tiers ...string) string {
	t.Helper()
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: tiers, Runtime: "r1"})
	t.ok(err)
	return th.ID
}

// write appends events of a type to a thread, as an owner that comes and goes.
func (t *suite) write(thread string, types ...string) {
	t.Helper()
	t.submit(thread)
	l := t.claim(thread, "writer", long)
	t.append(l, types...)
	t.release(l, false)
}

func (t *suite) append(l model.Lease, types ...string) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) {
		for _, typ := range types {
			_, err := f.Append(t.ctx, "", "", model.NewEvent{Type: typ})
			t.ok(err)
		}
	})
}

// follow reads a feed from a position until it holds want events, and checks
// that no thread's events are out of order.
func (t *suite) follow(read func(model.Position) (store.Page, error), after model.Position, want int) ([]store.Fed, model.Position) {
	t.Helper()
	var all []store.Fed
	last := map[string]int64{}
	for deadline := time.Now().Add(time.Minute); ; {
		p, err := read(after)
		t.ok(err)
		for _, e := range p.Events {
			if !after.Before(e.At) || p.To.Before(e.At) {
				t.Fatalf("event at %+v on a page from %+v to %+v", e.At, after, p.To)
			}
			if e.Seq <= last[e.ThreadID] {
				t.Fatalf("thread %s: event %d comes after event %d", e.ThreadID, e.Seq, last[e.ThreadID])
			}
			last[e.ThreadID] = e.Seq
			all = append(all, e)
		}
		if !after.Before(p.To) && p.More {
			t.Fatalf("a page from %+v has more and went to %+v", after, p.To)
		}
		if after.Before(p.To) {
			after = p.To
		}
		if !p.More && len(all) >= want {
			return all, after
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d events in the feed; want %d", len(all), want)
		}
		if !p.More {
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func (t *suite) tail(limit int) func(model.Position) (store.Page, error) {
	return func(after model.Position) (store.Page, error) { return t.s.Tail(t.ctx, after, limit) }
}

func (t *suite) feed(sel model.Selector, limit int) func(model.Position) (store.Page, error) {
	return func(after model.Position) (store.Page, error) { return t.s.Feed(t.ctx, sel, after, limit) }
}

func types(events []store.Fed) []string {
	out := []string{}
	for _, e := range events {
		out = append(out, e.Type)
	}
	return out
}

func testFeedSelectors(t *suite) {
	eng, deep, engineering := t.under("acme", "eng"), t.under("acme", "eng", "u17"), t.under("acme", "engineering")
	wild, literal, other := t.under("acme", "e%"), t.under("a_me", "eng"), t.under("other", "eng")
	t.write(eng, "eng")
	t.write(deep, "deep")
	t.write(engineering, "engineering")
	t.write(wild, "wild")
	t.write(literal, "literal")
	t.write(other, "other")

	// A tree of three levels.
	root := t.under("acme", "trees")
	turn := t.submit(root)
	l := t.claim(root, "w1", long)
	t.start(l, turn)
	child := t.spawn(l, turn, "a").ID
	cl := t.claim(child, "w2", long)
	t.start(cl, t.head(cl).ID)
	grandchild := t.spawn(cl, t.head(cl).ID, "a").ID
	t.append(l, "root")
	t.append(cl, "child")
	t.append(t.claim(grandchild, "w3", long), "grandchild")

	for _, limit := range []int{1, 3, 100} {
		for _, tc := range []struct {
			sel  model.Selector
			want []string
		}{
			{model.Selector{Thread: eng}, []string{"eng"}},
			{model.Selector{Thread: child}, []string{"child"}},
			{model.Selector{Tree: root}, []string{"root", "child", "grandchild"}},
			{model.Selector{Under: model.Scope{"acme", "eng"}}, []string{"eng", "deep"}},
			{model.Selector{Under: model.Scope{"acme", "eng", "u17"}}, []string{"deep"}},
			{model.Selector{Under: model.Scope{"acme", "e%"}}, []string{"wild"}},
			{model.Selector{Under: model.Scope{"a_me"}}, []string{"literal"}},
			{model.Selector{Under: model.Scope{"acme", "e"}}, []string{}},
			{model.Selector{Under: model.Scope{"nobody"}}, []string{}},
			{model.Selector{Under: model.Scope{"acme"}}, []string{"eng", "deep", "engineering", "wild", "root", "child", "grandchild"}},
			// Overlapping parts give each event once.
			{model.Selector{AnyOf: []model.Selector{{Thread: other}, {Tree: root}, {Thread: child},
				{Under: model.Scope{"acme", "eng"}}, {Under: model.Scope{"acme", "eng", "u17"}}}},
				[]string{"eng", "deep", "other", "root", "child", "grandchild"}},
			{model.Selector{Thread: "nobody"}, []string{}},
		} {
			got, _ := t.follow(t.feed(tc.sel, limit), model.Position{}, len(tc.want))
			if !slices.Equal(types(got), tc.want) {
				t.Errorf("limit %d, %+v: events %v; want %v", limit, tc.sel, types(got), tc.want)
			}
		}
	}

	// What an event in a feed says about itself and its thread.
	got, _ := t.follow(t.feed(model.Selector{Thread: grandchild}, 10), model.Position{}, 1)
	if e := got[0]; e.ThreadID != grandchild || e.Seq != 1 || e.Root != root || e.Scope.Path() != "acme/trees/" || e.Time.IsZero() {
		t.Errorf("the event is %+v", e)
	}

	// The rules cover what is created later.
	sel := model.Selector{AnyOf: []model.Selector{{Tree: root}, {Under: model.Scope{"acme", "eng"}}}}
	_, end := t.follow(t.feed(sel, 10), model.Position{}, 5)
	t.write(t.under("acme", "eng", "new"), "new thread")
	late := t.spawn(l, turn, "b").ID
	t.append(t.claim(late, "w4", long), "new child")
	got, _ = t.follow(t.feed(sel, 10), end, 2)
	t.equal(types(got), []string{"new thread", "new child"})
}

// A scope with little in a tenant with much is read without going through the
// tenant's events, and one with too many threads for that is read as well.
func testFeedNarrowScope(t *suite) {
	many := func(typ string, n int) []string { return slices.Repeat([]string{typ}, n) }
	one, two, loud := t.under("acme", "eng", "u1"), t.under("acme", "eng", "u2"), t.under("acme", "sales")
	t.write(one, "first")
	t.write(loud, many("loud", 300)...)
	t.write(two, "second")
	t.write(loud, many("loud", 300)...)
	t.write(one, "third")
	eng := model.Selector{Under: model.Scope{"acme", "eng"}}
	t.follow(t.tail(1000), model.Position{}, 603) // until nothing holds the feed up

	p, err := t.s.Feed(t.ctx, eng, model.Position{}, 10)
	t.ok(err)
	t.equal(types(p.Events), []string{"first", "second", "third"})
	t.equal(p.More, false)
	p, err = t.s.Feed(t.ctx, eng, p.Events[0].At, 1)
	t.ok(err)
	t.equal(types(p.Events), []string{"second"})
	t.equal(p.More, true)

	want := []string{"first", "second", "third"}
	for i := range 300 {
		typ := fmt.Sprint("n", i)
		t.write(t.under("acme", "eng", "many"), typ)
		want = append(want, typ)
	}
	for _, limit := range []int{7, 1000} {
		got, _ := t.follow(t.feed(eng, limit), model.Position{}, len(want))
		t.equal(types(got), want)
	}
}

// A transaction that commits late isn't skipped. While it is open, a reader
// waits at the place where its events go, and then sees both.
func testFeedLateCommit(t *suite) {
	if !t.concurrent() {
		t.Skip("only one transaction writes at a time")
	}
	early, late := t.under("acme", "a"), t.under("acme", "b")
	t.submit(early)
	t.submit(late)
	first, second := t.claim(early, "w1", long), t.claim(late, "w2", long)
	all := model.Selector{Under: model.Scope{"acme"}}

	appended, finish := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- t.s.Fenced(t.ctx, first, func(f store.Fenced) error {
			_, err := f.Append(t.ctx, "", "", model.NewEvent{Type: "early 1"})
			close(appended)
			if err == nil {
				<-finish
				_, err = f.Append(t.ctx, "", "", model.NewEvent{Type: "early 2"})
			}
			return err
		})
	}()
	<-appended
	t.append(second, "late 1", "late 2")

	for name, read := range map[string]func(model.Position) (store.Page, error){"Tail": t.tail(100), "Feed": t.feed(all, 100)} {
		p, err := read(model.Position{})
		t.ok(err)
		if len(p.Events) != 0 || p.More || !p.Waiting {
			t.Errorf("%s while the first transaction is open: %+v; want nothing yet, and waiting", name, p)
		}
		if !p.End.Before(p.Stored) {
			t.Errorf("%s says that all is stored up to %+v and can be read up to %+v", name, p.Stored, p.End)
		}
	}
	reader, err := t.s.Tail(t.ctx, model.Position{}, 0)
	t.ok(err)
	close(finish)
	t.ok(<-done)

	want := []string{"early 1", "early 2", "late 1", "late 2"}
	for name, read := range map[string]func(model.Position) (store.Page, error){
		"Tail": t.tail(3), "Feed": t.feed(all, 3), "by thread": t.feed(model.Selector{AnyOf: []model.Selector{{Thread: early}, {Thread: late}}}, 3)} {
		// Also from the place that the reader had come to meanwhile.
		for _, from := range []model.Position{{}, reader.To} {
			if got, _ := t.follow(read, from, 4); !slices.Equal(types(got), want) {
				t.Errorf("%s from %+v: %v; want %v", name, from, types(got), want)
			}
		}
	}
}

// A transaction can get its id before it gets the thread. Its events still come
// after those that were stored in between.
func testFeedOrderInThread(t *suite) {
	if !t.concurrent() {
		t.Skip("only one transaction writes at a time")
	}
	thread := t.under("acme")
	turn := t.submit(thread)
	l := t.claim(thread, "w1", long)
	t.start(l, turn)
	children := []string{t.spawn(l, turn, "a").ID, t.spawn(l, turn, "b").ID}
	slices.Sort(children)
	second := t.claim(children[1], "w2", long)

	// FencedTree locks the first child, which gives it an id, and waits for
	// the second. Only then does another transaction lock the thread.
	holding, finish, done := make(chan struct{}), make(chan struct{}), make(chan error, 2)
	go func() {
		done <- t.s.Fenced(t.ctx, second, func(store.Fenced) error { close(holding); <-finish; return nil })
	}()
	<-holding
	go func() {
		done <- t.s.FencedTree(t.ctx, l, func(f store.Fenced) error {
			_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "first id"})
			return err
		})
	}()
	time.Sleep(200 * time.Millisecond)
	t.append(l, "first lock")
	close(finish)
	t.ok(errors.Join(<-done, <-done))
	t.append(l, "last")
	got, _ := t.follow(t.tail(100), model.Position{}, 3)
	t.equal(types(got), []string{"first lock", "first id", "last"})
}

// concurrent reports whether transactions on two threads can run at once.
func (t *suite) concurrent() bool { return t.db.Pool() != nil }

func testFeedGeneration(t *suite) {
	thread := t.under("acme")
	t.write(thread, "before")
	before, err := t.s.Tail(t.ctx, model.Position{}, 0)
	t.ok(err)
	raised, err := t.s.RaiseGeneration(t.ctx)
	t.ok(err)
	again, err := t.s.RaiseGeneration(t.ctx)
	t.ok(err)
	if !(before.Generation < raised && raised < again) {
		t.Fatalf("generations %d, %d, %d; want them to rise", before.Generation, raised, again)
	}
	t.write(thread, "after")
	got, _ := t.follow(t.tail(100), model.Position{}, 2)
	t.equal(types(got), []string{"before", "after"})
	p, err := t.s.Feed(t.ctx, model.Selector{Thread: thread}, model.Position{}, 0)
	t.ok(err)
	t.equal(p.Generation, again)
}

// Each raise after a restore gives a number of its own, although all start from
// the same backup, and also where the clock is behind the backup's.
func testFeedGenerationsDiffer(t *suite) {
	for name, backup := range map[string]int64{"a moment ago": time.Now().Unix()<<31 - 1, "the clock is behind": time.Now().Add(24*time.Hour).Unix() << 31} {
		seen := map[int64]bool{}
		for range 5 {
			t.db.Exec(t, `UPDATE feed SET generation = $1`, backup)
			g, err := t.s.RaiseGeneration(t.ctx)
			t.ok(err)
			if g <= backup || seen[g] {
				t.Errorf("%s: generation %d from a backup with %d, and before it there were %v", name, g, backup, seen)
			}
			seen[g] = true
		}
	}
}

// Whatever many writers do at once, a reader that starts anywhere and reads
// while they write misses nothing.
func stressFeed(t *suite) {
	const writers, rounds = 12, 25
	total := writers * rounds * 2
	root := t.under("acme", "root")
	turn := t.submit(root)
	rl := t.claim(root, "root", long)
	t.start(rl, turn)
	leases := make([]model.Lease, writers)
	for i := range leases {
		id := t.under("acme", fmt.Sprint(i%3))
		if i%4 == 0 {
			id = t.spawn(rl, turn, fmt.Sprint(i)).ID
		} else {
			t.submit(id)
		}
		leases[i] = t.claim(id, "w", long)
	}
	var wg sync.WaitGroup
	readers := []func(model.Position) (store.Page, error){t.tail(7), t.tail(1000), t.feed(model.Selector{Under: model.Scope{"acme"}}, 7),
		t.feed(model.Selector{AnyOf: []model.Selector{{Tree: root}, {Under: model.Scope{"acme", "0"}}, {Under: model.Scope{"acme", "1"}},
			{Under: model.Scope{"acme", "2"}}}}, 20)}
	for _, read := range readers {
		wg.Go(func() {
			var at model.Position
			var n int
			last := map[string]int64{}
			for n < total && t.ctx.Err() == nil {
				p, err := read(at)
				if err != nil {
					t.Error(err)
					return
				}
				for _, e := range p.Events {
					if e.Seq != last[e.ThreadID]+1 {
						t.Errorf("thread %s: event %d comes after %d", e.ThreadID, e.Seq, last[e.ThreadID])
						return
					}
					last[e.ThreadID]++
					n++
				}
				if at.Before(p.To) {
					at = p.To
				}
				time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
			}
			if n != total {
				t.Errorf("a reader saw %d events; want %d", n, total)
			}
		})
	}
	t.parallel(writers, func(i int) error {
		for r := range rounds {
			if err := t.s.Fenced(t.ctx, leases[i], func(f store.Fenced) error {
				for range 2 {
					if _, err := f.Append(t.ctx, "", "", model.NewEvent{Type: "x", Data: json.RawMessage(fmt.Sprint(r))}); err != nil {
						return err
					}
					time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
	wg.Wait()
}

func testThreadsAndTextStep(t *suite) {
	l, turn := t.running("acme", "w1")
	other := t.under("other", "x")
	got, err := t.s.Threads(t.ctx, []string{l.Thread, other, "nobody", "00000000-0000-4000-8000-000000000000"})
	t.ok(err)
	slices.SortFunc(got, func(a, b model.Thread) int { return len(a.Scope) - len(b.Scope) })
	if len(got) != 2 || got[0].ID != l.Thread || got[1].ID != other || got[1].Scope.Path() != "other/x/" || got[1].RootID != other {
		t.Fatalf("threads %+v", got)
	}

	step := model.Step{TurnID: turn, Key: "k", Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 2, Epoch: l.Epoch, TextEnd: 7}
	_, _, err = t.s.TextStep(t.ctx, l, turn, "k")
	t.is(err, model.ErrInvalid)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, step))
		got, err := f.Step(t.ctx, turn, "k")
		t.ok(err)
		t.equal(*got, step)
	})
	th, attempt, err := t.s.TextStep(t.ctx, l, turn, "k")
	t.ok(err)
	if th.ID != l.Thread || th.RootID != l.Thread || th.Scope.Path() != "acme/" || attempt != 2 {
		t.Fatalf("thread %+v, attempt %d", th, attempt)
	}
	_, _, err = t.s.TextStep(t.ctx, l, "nobody", "k")
	t.is(err, model.ErrInvalid)
	stale := l
	stale.Epoch++
	_, _, err = t.s.TextStep(t.ctx, stale, turn, "k")
	t.is(err, model.ErrLeaseLost)
	t.fenced(l, func(f store.Fenced) {
		step.State = model.StepDone
		t.ok(f.PutStep(t.ctx, step))
	})
	_, _, err = t.s.TextStep(t.ctx, l, turn, "k")
	t.is(err, model.ErrInvalid)
}

// The events of a deleted thread are gone from the feed, and it goes on.
func testFeedDelete(t *suite) {
	gone, stays := t.under("acme"), t.under("acme")
	t.write(gone, "gone")
	t.write(stays, "stays")
	deletes := func() int64 {
		t.Helper()
		p, err := t.s.Tail(t.ctx, model.Position{}, 0)
		t.ok(err)
		return p.Deletes
	}
	before := deletes()
	t.ok(t.s.Delete(t.ctx, gone, false))
	if deletes() == before {
		t.Error("a page doesn't tell that a thread was deleted")
	}
	before = deletes()
	t.is(t.s.Delete(t.ctx, gone, false), model.ErrNotFound)
	t.ok(t.s.Delete(t.ctx, t.under("acme"), true))
	if deletes() != before+1 {
		t.Errorf("%d deletes after one more than %d", deletes(), before)
	}
	t.write(stays, "later")
	got, _ := t.follow(t.tail(1), model.Position{}, 2)
	t.equal(types(got), []string{"stays", "later"})
}

func testNotifier(t *suite) {
	n := t.s.Notifier()
	if n == nil {
		t.Skip("this database can't carry messages")
	}
	ctx, cancel := context.WithCancel(t.ctx)
	ready, got, done := make(chan struct{}), make(chan string, 10), make(chan error, 1)
	go func() { done <- n.Listen(ctx, func() { close(ready) }, func(p string) { got <- p }) }()
	<-ready
	s, err := n.Sender(t.ctx)
	t.ok(err)
	defer s.Close()
	most := string(slices.Repeat([]byte("x"), n.MaxPayload()))
	t.ok(s.Send(t.ctx, []string{"a", most}))
	for _, want := range []string{"a", most} {
		if p := <-got; p != want {
			t.Fatalf("got a message of %d bytes; want %d", len(p), len(want))
		}
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("Listen ended without a reason")
	}
}
