package feed_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// A piece of early text passes its check at one instance and can reach the readers of
// another much later: the bus between them has no deadline. These tests hold such a
// piece back while its turn ends, its step begins again, its thread is deleted or the
// generation is raised, and then hand it to a feed. Nobody may get it: not a reader
// who is there, not one who joins later, at a feed that saw it happen, one that has
// forgotten, and one that only began to follow the log afterwards.
//
// No test here waits for a clock. What decides is what the check saw of the store.

// checked is a piece as it leaves its check now. turn is "" for the steps that the
// rig's events belong to.
func (r *rig) checked(thread, turn, step string, attempt int, offset int64, text string) feed.Text {
	r.Helper()
	return feed.Text{Scope: model.Scope{"acme"}, Root: thread, Seen: r.now(),
		EarlyText: model.EarlyText{Thread: thread, Turn: turn, Step: step, Attempt: attempt, Offset: offset, Text: text}}
}

// nothingOf shows that no reader of the feed has text of these steps, or gets it by
// joining. A piece that is checked now takes the same way, and arrives.
func (r *rig) nothingOf(readers []*sink, keys ...string) {
	r.Helper()
	proof := r.thread("acme")
	r.feed.Text(r.checked(proof, "", "proof", 1, 0, "in time"))
	joined := r.follow(acme, feed.Start{})
	defer joined.stop()
	for _, s := range append(readers, joined) {
		r.until(s, "the text that is in time", func() bool { return s.texts[proof+"proof"] == "in time" })
		s.mu.Lock()
		for _, k := range keys {
			if s.texts[k] != "" {
				r.Errorf("a reader has the text %q of %s", s.texts[k], k)
			}
		}
		s.mu.Unlock()
	}
}

// later is an instance on the same database whose feed begins to follow the log now.
func (r *rig) later() (*rig, *sink) {
	r.Helper()
	b := r.another(feed.Options{})
	s := b.follow(acme, feed.Start{})
	b.live(s)
	return b, s
}

func TestLateTextAfterTheEndOfItsTurn(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	turn := r.turnOf(a)
	s := r.follow(acme, feed.Start{})
	r.live(s)

	// The feed knows the first step, and not the second.
	r.feed.Text(r.checked(a, turn, "known", 1, 0, "one"))
	r.until(s, "the text", func() bool { return s.texts[a+"known"] == "one" })
	late := []feed.Text{r.checked(a, turn, "known", 1, 3, " two"), r.checked(a, turn, "new", 1, 0, "new")}

	r.addTurn(a, turn, ev(model.EventTurnEnded))
	r.events(s, model.EventTurnEnded)
	deliver := func(on *rig) {
		for _, p := range late {
			on.feed.Text(p)
		}
	}
	deliver(r)
	r.nothingOf([]*sink{s}, a+"new")
	s.mu.Lock()
	if got := s.texts[a+"known"]; got != "one" {
		t.Errorf("the text of the step that was known is %q after its turn ended", got)
	}
	s.mu.Unlock()

	// The feed lets go of what it knew of the turn. The pieces are as old as before.
	r.feed.Forget()
	deliver(r)
	r.nothingOf([]*sink{s}, a+"new")
	s.mu.Lock()
	if got := s.texts[a+"known"]; got != "one" {
		t.Errorf("the text of the step that was known is %q after the feed forgot its turn", got)
	}
	s.mu.Unlock()

	// An instance that began to follow the log after the end has never read it.
	b, sb := r.later()
	deliver(b)
	b.nothingOf([]*sink{sb}, a+"known", a+"new")
}

func TestLateTextOfAnAttemptBefore(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	late := r.checked(a, "", "k", 1, 0, "old")

	// The thread was taken over, and the step runs again.
	r.addStep(a, "k", model.NewEvent{Type: model.EventStepRetried, Data: json.RawMessage(`{"attempt":2}`)})
	r.events(s, model.EventStepRetried)
	r.feed.Text(late)
	r.nothingOf([]*sink{s}, a+"k")

	r.feed.Forget()
	r.feed.Text(late)
	r.nothingOf([]*sink{s}, a+"k")

	b, sb := r.later()
	b.feed.Text(late)
	b.nothingOf([]*sink{sb}, a+"k")

	// The new attempt gets through everywhere.
	for _, on := range []*rig{r, b} {
		on.feed.Text(on.checked(a, "", "k", 2, 0, "new"))
	}
	r.until(s, "the new attempt", func() bool { return s.texts[a+"k"] == "new" })
	b.until(sb, "the new attempt", func() bool { return sb.texts[a+"k"] == "new" })
}

func TestLateTextOfADeletedThread(t *testing.T) {
	r := newRig(t, feed.Options{})
	kept, unknown := r.thread("acme"), r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	// The feed keeps text of the first thread, and nothing of the second.
	r.feed.Text(r.checked(kept, "", "k", 1, 0, "one"))
	r.until(s, "the text", func() bool { return s.texts[kept+"k"] == "one" })
	late := []feed.Text{r.checked(kept, "", "k", 1, 3, " two"), r.checked(kept, "", "other", 1, 0, "other"), r.checked(unknown, "", "k", 1, 0, "unknown")}

	for _, id := range []string{kept, unknown} {
		r.ok(r.db.Store.Delete(t.Context(), id, false))
	}
	r.feed.Heard(bus.Deleted)
	deletes := r.now().Deletes
	r.until(s, "the deletes to be noticed", func() bool { return r.feed.Deletes() == deletes })
	deliver := func(on *rig) {
		for _, p := range late {
			on.feed.Text(p)
		}
	}
	keys := []string{kept + "other", unknown + "k"}
	deliver(r)
	r.nothingOf([]*sink{s}, keys...)
	r.feed.Forget()
	deliver(r)
	r.nothingOf([]*sink{s}, keys...)
	s.mu.Lock()
	if got := s.texts[kept+"k"]; got != "one" {
		t.Errorf("the text of the deleted thread is %q", got)
	}
	s.mu.Unlock()

	b, sb := r.later()
	deliver(b)
	b.nothingOf([]*sink{sb}, append(keys, kept+"k")...)
}

func TestLateTextOfAGenerationBefore(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	r.feed.Text(r.checked(a, "", "known", 1, 0, "one"))
	r.until(s, "the text", func() bool { return s.texts[a+"known"] == "one" })
	late := []feed.Text{r.checked(a, "", "known", 1, 3, " two"), r.checked(a, "", "new", 1, 0, "new")}

	_, err := r.db.Store.RaiseGeneration(t.Context())
	r.ok(err)
	r.until(s, "a reload", func() bool { return s.reloads > 0 })
	for _, p := range late {
		r.feed.Text(p)
	}
	r.nothingOf([]*sink{s}, a+"new")
	s.mu.Lock()
	if got := s.texts[a+"known"]; got != "one" {
		t.Errorf("the text of the step is %q in the next generation", got)
	}
	s.mu.Unlock()
}

// The rules drop no more than they must. A piece that was on its way for long gets
// through if its turn still runs and the feed has followed the log since before its
// check, whatever else was stored meanwhile.
func TestLateTextOfARunningTurn(t *testing.T) {
	r := newRig(t, feed.Options{})
	a, b := r.thread("acme"), r.thread("acme")
	turn := r.turnOf(a)
	s := r.follow(acme, feed.Start{})
	r.live(s)
	r.feed.Text(r.checked(a, turn, "known", 1, 0, "one"))
	r.until(s, "the text", func() bool { return s.texts[a+"known"] == "one" })
	late := []feed.Text{r.checked(a, turn, "known", 1, 3, " two"), r.checked(a, turn, "new", 1, 0, "new")}

	// Another turn ends, and the log moves on.
	r.addTurn(b, r.turnOf(b), ev(model.EventTurnEnded))
	r.add(a, ev("more"))
	r.events(s, model.EventTurnEnded, "more")
	for _, p := range late {
		r.feed.Text(p)
	}
	joined := r.follow(acme, feed.Start{})
	for _, s := range []*sink{s, joined} {
		r.until(s, "the late text of the step that was unknown", func() bool { return s.texts[a+"new"] == "new" })
	}
	r.until(s, "the late text of the step that was known", func() bool { return s.texts[a+"known"] == "one two" })

	// Another thread is deleted. The feed isn't told which, so of a step that it
	// doesn't know it drops what was checked before, and of the others nothing.
	late = []feed.Text{r.checked(a, turn, "known", 1, 7, " three"), r.checked(a, turn, "newer", 1, 0, "newer")}
	r.ok(r.db.Store.Delete(t.Context(), r.thread("acme"), false))
	r.feed.Heard(bus.Deleted)
	deletes := r.now().Deletes
	r.until(s, "the delete to be noticed", func() bool { return r.feed.Deletes() == deletes })
	for _, p := range late {
		r.feed.Text(p)
	}
	r.until(s, "the late text of the step that was known", func() bool { return s.texts[a+"known"] == "one two three" })
	r.nothingOf([]*sink{s}, a+"newer")
	r.feed.Text(r.checked(a, turn, "newer", 1, 0, "newer"))
	r.until(s, "the text that was checked after the delete", func() bool { return s.texts[a+"newer"] == "newer" })
}

// What a check saw is all that a feed goes by, so it must say the truth: a check that
// began after the end of a turn was read can't have found the turn running.
func TestNowIsWhatAChecksSees(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	turn := r.turnOf(a)
	r.ok(r.db.Store.Fenced(t.Context(), r.leases[a], func(f store.Fenced) error {
		return f.PutStep(t.Context(), model.Step{TurnID: turn, Key: "k", Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 1, Epoch: r.leases[a].Epoch})
	}))
	got, err := r.db.Store.TextSteps(t.Context(), []store.TextKey{{Lease: r.leases[a], Turn: turn, Step: "k"}})
	r.ok(err)
	now := r.now()
	if seen := got[0].Seen; !got[0].Held || seen.Generation != now.Generation || seen.Deletes != now.Deletes || now.At.Before(seen.At) {
		t.Errorf("a check saw %+v, and the log's end says %+v", got[0], now)
	}
}

// Events were stored for a tenant that no reader here follows, so the feed did
// not read them when it was told. A reader of that tenant who comes then has
// them before it hears that it has everything: the poll is an hour away.
func TestUnreadTenantIsReadForAReaderWhoComes(t *testing.T) {
	r := newRig(t, feed.Options{Poll: time.Hour})
	other, thread := r.thread("other"), r.thread("acme")
	keeps := r.follow(model.Selector{Under: model.Scope{"other"}}, feed.Start{})
	r.live(keeps)
	store := func(typ string) {
		t.Helper()
		r.mu.Lock()
		l := r.leases[thread]
		r.mu.Unlock()
		r.ok(r.db.Store.Fenced(t.Context(), l, func(f store.Fenced) error {
			_, err := f.Append(t.Context(), "", "", ev(typ))
			return err
		}))
		r.feed.Heard(bus.Stored, "acme")
	}
	// A reader that was there before knows a place in the log, and goes.
	was := r.follow(acme, feed.Start{})
	r.live(was)
	for i := range 20 {
		was.stop()
		<-was.done
		was.mu.Lock()
		from := was.cursor
		was.mu.Unlock()
		// The place is one that the feed has in memory, so the reader joins it
		// without a read of its own.
		store(fmt.Sprintf("unread %d", i))
		was = r.follow(acme, feed.Start{Cursor: &from})
		r.live(was)
		was.mu.Lock()
		got := slices.Clone(was.got)
		was.mu.Unlock()
		if len(got) != 1 || got[0] != fmt.Sprintf("unread %d", i) {
			t.Fatalf("the reader heard that it has everything with the events %v after %d were stored", got, i+1)
		}
	}
	// And the feed still serves the one who was there.
	r.add(other, ev("for the other"))
	r.events(keeps, "for the other")
}

// A reader can be ahead of the feed: it begins where the log ends now, or its own
// read of the database went that far, and the feed has not read the end of a turn
// yet whose early text it still keeps. That text is not for this reader, for whom
// the turn is over.
func TestNoEarlyTextForAReaderAheadOfTheFeed(t *testing.T) {
	r := newRig(t, feed.Options{Poll: time.Hour})
	a := r.thread("acme")
	turn := r.turnOf(a)
	keeps := r.follow(acme, feed.Start{})
	r.live(keeps)
	r.feed.Text(r.checked(a, turn, "k", 1, 0, "Hel"))
	r.until(keeps, "the early text", func() bool { return keeps.texts[a+"k"] == "Hel" })
	// The turn ends, and nobody tells the feed.
	r.mu.Lock()
	l := r.leases[a]
	r.mu.Unlock()
	r.ok(r.db.Store.Fenced(t.Context(), l, func(f store.Fenced) error {
		_, err := f.Append(t.Context(), turn, "", ev(model.EventTurnEnded))
		return err
	}))
	ahead := r.follow(model.Selector{Thread: a}, feed.Start{}) // from after the end
	r.until(ahead, "a checkpoint", func() bool { return len(ahead.checks) > 0 })
	time.Sleep(150 * time.Millisecond) // several rounds of early text
	ahead.mu.Lock()
	got := ahead.texts[a+"k"]
	ahead.mu.Unlock()
	if got != "" {
		t.Fatalf("the reader got the early text %q after the end of its turn", got)
	}
	// Once the feed has read the end too, it goes on for both.
	r.feed.Heard(bus.Stored)
	r.events(keeps, model.EventTurnEnded)
	r.add(a, ev("more"))
	r.events(ahead, "more")
	ahead.mu.Lock()
	defer ahead.mu.Unlock()
	if got := ahead.texts[a+"k"]; got != "" {
		t.Fatalf("the reader got the early text %q after the end of its turn", got)
	}
}
