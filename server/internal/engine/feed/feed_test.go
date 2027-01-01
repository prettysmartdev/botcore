package feed_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// spy counts the reads that single readers cause, and can fail all reads.
type spy struct {
	store.Store
	feeds, running, most atomic.Int64
	broken               atomic.Bool
	failed               atomic.Int64 // reads for all readers
	waited               atomic.Int64 // reads for all readers that found an older transaction open
	threads              atomic.Bool  // only looking for threads fails
	held                 atomic.Bool  // reads wait in hold, which is set before
	hold                 func(model.Selector)
}

func (s *spy) Threads(ctx context.Context, ids []string) ([]model.Thread, error) {
	if s.broken.Load() || s.threads.Load() {
		return nil, model.ErrUnavailable
	}
	return s.Store.Threads(ctx, ids)
}

func (s *spy) Tail(ctx context.Context, after model.Position, limit int) (store.Page, error) {
	p, err := s.Store.Tail(ctx, after, limit)
	if s.broken.Load() {
		s.failed.Add(1)
		return store.Page{}, model.ErrUnavailable
	}
	if err == nil && p.Waiting() {
		s.waited.Add(1)
	}
	return p, err
}

func (s *spy) Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (store.Page, error) {
	s.feeds.Add(1)
	n := s.running.Add(1)
	defer s.running.Add(-1)
	for m := s.most.Load(); n > m && !s.most.CompareAndSwap(m, n); m = s.most.Load() {
	}
	time.Sleep(time.Millisecond)
	if s.held.Load() {
		s.hold(sel)
	}
	if s.broken.Load() {
		return store.Page{}, model.ErrUnavailable
	}
	return s.Store.Feed(ctx, sel, after, limit)
}

type rig struct {
	*testing.T
	db     *dbtest.DB
	st     *spy
	feed   *feed.Feed
	leases map[string]model.Lease
	mu     sync.Mutex
}

// testOptions sets what a test leaves out to what botcore uses.
func testOptions(o feed.Options) feed.Options {
	tuned := config.Tuned()
	o.Poll, o.Checkpoint = cmp.Or(o.Poll, time.Second), cmp.Or(o.Checkpoint, tuned.FeedCheckpoint)
	o.Page, o.Recent, o.Queue = cmp.Or(o.Page, tuned.FeedPage), cmp.Or(o.Recent, tuned.FeedRecent), cmp.Or(o.Queue, tuned.FeedQueue)
	o.Logger = cmp.Or(o.Logger, slog.Default())
	return o
}

// The feed has no value of its own, but for how many readers may catch up at once.
func TestNewChecksOptions(t *testing.T) {
	st := dbtest.Open(t).Store
	for name, without := range map[string]func(*feed.Options){
		"":                 func(*feed.Options) {},
		"a poll interval":  func(o *feed.Options) { o.Poll = 0 },
		"a checkpoint":     func(o *feed.Options) { o.Checkpoint = 0 },
		"a page":           func(o *feed.Options) { o.Page = 0 },
		"what is kept":     func(o *feed.Options) { o.Recent = 0 },
		"a reader's queue": func(o *feed.Options) { o.Queue = 0 },
		"a logger":         func(o *feed.Options) { o.Logger = nil },
	} {
		o := testOptions(feed.Options{})
		without(&o)
		if _, err := feed.New(st, o); (err == nil) != (name == "") {
			t.Errorf("New with options without %q: %v", name, err)
		}
	}
}

func newRig(t *testing.T, o feed.Options) *rig {
	db := dbtest.Open(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := &rig{T: t, db: db, st: &spy{Store: db.Store}, leases: map[string]model.Lease{}}
	r.run(o)
	return r
}

// another is an instance on the same database.
func (r *rig) another(o feed.Options) *rig {
	b := &rig{T: r.T, db: r.db, st: &spy{Store: r.db.Store}, leases: map[string]model.Lease{}}
	b.run(o)
	return b
}

func (r *rig) run(o feed.Options) {
	if o.Poll == 0 {
		o.Poll = 20 * time.Millisecond
	}
	var err error
	r.feed, err = feed.New(r.st, testOptions(o))
	r.ok(err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.feed.Run(ctx); close(done) }()
	r.Cleanup(func() { cancel(); <-done })
}

func (r *rig) ok(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

func (r *rig) thread(tiers ...string) string {
	r.Helper()
	th, err := r.db.Store.CreateThread(r.Context(), store.NewThread{Scope: tiers, Runtime: "r"})
	r.ok(err)
	_, _, err = r.db.Store.Submit(r.Context(), th.ID, store.Submission{})
	r.ok(err)
	l, err := r.db.Store.Claim(r.Context(), th.ID, "w", time.Hour)
	r.ok(err)
	r.mu.Lock()
	r.leases[th.ID] = *l
	r.mu.Unlock()
	return th.ID
}

// add stores events and tells the feed.
func (r *rig) add(thread string, events ...model.NewEvent) {
	r.Helper()
	r.addStep(thread, "", events...)
}

// turnOf returns the thread's queued turn.
func (r *rig) turnOf(thread string) (id string) {
	r.Helper()
	r.ok(r.db.Store.Fenced(r.Context(), r.leases[thread], func(f store.Fenced) error {
		turn, err := f.HeadTurn(r.Context())
		if err == nil {
			id = turn.ID
		}
		return err
	}))
	return id
}

func (r *rig) addStep(thread, step string, events ...model.NewEvent) {
	r.Helper()
	r.addTo(thread, "", step, events...)
}

func (r *rig) addTurn(thread, turn string, events ...model.NewEvent) {
	r.Helper()
	r.addTo(thread, turn, "", events...)
}

func (r *rig) addTo(thread, turn, step string, events ...model.NewEvent) {
	r.Helper()
	r.mu.Lock()
	l := r.leases[thread]
	r.mu.Unlock()
	r.ok(r.db.Store.Fenced(r.Context(), l, func(f store.Fenced) error {
		_, err := f.Append(r.Context(), turn, step, events...)
		return err
	}))
	r.feed.Heard(bus.Stored)
}

func ev(typ string) model.NewEvent { return model.NewEvent{Type: typ} }

func (r *rig) storeText(thread, step string, attempt int, offset int64, text string) {
	r.Helper()
	data, _ := json.Marshal(map[string]any{"attempt": attempt, "offset": offset, "text": text})
	r.addStep(thread, step, model.NewEvent{Type: model.EventStepText, Data: data})
}

// now is what a check of early text sees of the store at this moment.
func (r *rig) now() store.Seen {
	r.Helper()
	p, err := r.db.Store.Tail(r.Context(), model.Position{}, 0)
	r.ok(err)
	return store.Seen{Generation: p.Generation, At: p.End, Deletes: p.Deletes}
}

// early is a piece whose check was now.
func (r *rig) early(thread, step string, attempt int, offset int64, text string) {
	r.Helper()
	r.feed.Text(r.checked(thread, "", step, attempt, offset, text))
}

// sink records what a reader gets. Its text is merged as the proto says.
type sink struct {
	mu      sync.Mutex
	got     []string
	last    map[string]int64
	texts   map[string]string
	attempt map[string]int
	early   int
	cursor  model.Cursor
	live    int
	checks  []bool // what the checkpoints say
	reloads int
	wrong   []string
	stop    context.CancelFunc
	done    chan error
	block   chan struct{} // if set, every event waits for it
}

func (s *sink) Event(e model.Event, c model.Cursor) error {
	if s.block != nil {
		<-s.block
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last[e.ThreadID] != 0 && e.Seq != s.last[e.ThreadID]+1 {
		s.wrong = append(s.wrong, fmt.Sprintf("thread %s: %d after %d", e.ThreadID, e.Seq, s.last[e.ThreadID]))
	}
	s.last[e.ThreadID] = e.Seq
	s.got = append(s.got, e.Type)
	s.moved(c)
	if e.Type == model.EventStepText || e.Type == model.EventStepRetried {
		var d struct {
			Attempt int
			Offset  int64
			Text    string
		}
		_ = json.Unmarshal(e.Data, &d)
		s.merge(e.ThreadID+e.StepKey, d.Attempt, d.Offset, d.Text, true)
	}
	return nil
}

func (s *sink) moved(c model.Cursor) {
	if c.At.Before(s.cursor.At) && c.Generation == s.cursor.Generation {
		s.wrong = append(s.wrong, fmt.Sprintf("the cursor went back from %s to %s", s.cursor, c))
	}
	s.cursor = c
}

func (s *sink) merge(k string, attempt int, offset int64, text string, stored bool) {
	if attempt < s.attempt[k] {
		return
	}
	if attempt > s.attempt[k] {
		s.attempt[k], s.texts[k] = attempt, ""
	}
	have := int64(len(s.texts[k]))
	if offset > have {
		if stored {
			s.wrong = append(s.wrong, fmt.Sprintf("stored text at %d after %d", offset, have))
		}
		return
	}
	if end := offset + int64(len(text)); end > have {
		s.texts[k] += text[have-offset:]
	}
}

func (s *sink) Text(t model.EarlyText) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.early += len(t.Text)
	s.merge(t.Thread+t.Step, t.Attempt, t.Offset, t.Text, false)
	return nil
}

func (s *sink) Checkpoint(c model.Cursor, live bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.moved(c)
	s.checks = append(s.checks, live)
	if live {
		s.live++
	}
	return nil
}

func (s *sink) Reload(c model.Cursor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reloads++
	s.cursor = c
	return nil
}

func (s *sink) lives() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

func newSink() *sink {
	return &sink{last: map[string]int64{}, texts: map[string]string{}, attempt: map[string]int{}, done: make(chan error, 1)}
}

func (r *rig) follow(sel model.Selector, start feed.Start) *sink {
	return r.followWith(sel, start, newSink())
}

func (r *rig) followWith(sel model.Selector, start feed.Start, s *sink) *sink {
	ctx, cancel := context.WithCancel(r.Context())
	s.stop = cancel
	ended := make(chan struct{})
	go func() { defer close(ended); s.done <- r.feed.Follow(ctx, sel, start, s) }()
	r.Cleanup(func() { cancel(); <-ended })
	return s
}

// until waits for something about a reader.
func (r *rig) until(s *sink, what string, ok func() bool) {
	r.Helper()
	defer func() {
		if r.Failed() {
			s.mu.Lock()
			defer s.mu.Unlock()
			r.Logf("%s: events %.300v, %d reloads, cursor %s", what, s.got, s.reloads, s.cursor)
		}
	}()
	await.Until(r, what, func() bool {
		s.mu.Lock()
		yes, wrong := ok(), s.wrong
		s.mu.Unlock()
		if len(wrong) > 0 {
			r.Fatal(wrong)
		}
		return yes
	})
}

func (r *rig) events(s *sink, want ...string) {
	r.Helper()
	r.until(s, fmt.Sprintf("events %.300v", want), func() bool { return len(s.got) >= len(want) })
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.got, want) {
		r.Fatalf("events %.300v; want %.300v", s.got, want)
	}
}

func (r *rig) live(s *sink) {
	r.Helper()
	r.until(s, "the reader to be live", func() bool { return s.live > 0 })
}

func (r *rig) ends(s *sink, want error) {
	r.Helper()
	if err := await.Get(r, "the subscription to end", s.done); !errors.Is(err, want) {
		r.Fatalf("the subscription ended with %v; want %v", err, want)
	}
}

func (s *sink) place() feed.Start {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.cursor
	return feed.Start{Cursor: &c}
}

var acme = model.Selector{Under: model.Scope{"acme"}}

func TestStartAndResume(t *testing.T) {
	r := newRig(t, feed.Options{Page: 2, Checkpoint: 100 * time.Millisecond})
	a, b := r.thread("acme"), r.thread("other")
	r.add(a, ev("1"), ev("2"), ev("3"))
	r.add(b, ev("x"))

	all := r.follow(acme, feed.Start{Beginning: true})
	r.events(all, "1", "2", "3")
	r.live(all)
	now := r.follow(acme, feed.Start{})
	r.live(now)
	r.add(b, ev("y"))
	r.add(a, ev("4"))
	r.events(all, "1", "2", "3", "4")
	r.events(now, "4")

	// Gone for a while, and back.
	now.stop()
	r.ends(now, context.Canceled)
	r.add(a, ev("5"), ev("6"), ev("7"))
	c := r.thread("acme", "new")
	r.add(c, ev("8"))
	again := r.follow(acme, now.place())
	r.events(again, "5", "6", "7", "8")
	r.events(all, "1", "2", "3", "4", "5", "6", "7", "8")

	// A quiet reader's cursor moves on, and it hears that the stream lives.
	all.mu.Lock()
	before, lives := all.cursor, all.live
	all.mu.Unlock()
	r.add(b, ev("z"))
	r.until(all, "the cursor to move", func() bool { return before.At.Before(all.cursor.At) && all.live > lives+1 })
}

func TestSelectorsOfReaders(t *testing.T) {
	r := newRig(t, feed.Options{})
	a, b := r.thread("acme", "eng"), r.thread("acme", "engineering")
	one := r.follow(model.Selector{Thread: a}, feed.Start{})
	tree := r.follow(model.Selector{Tree: b}, feed.Start{})
	under := r.follow(model.Selector{Under: model.Scope{"acme", "eng"}}, feed.Start{})
	both := r.follow(model.Selector{AnyOf: []model.Selector{{Thread: a}, {Tree: a}, acme}}, feed.Start{})
	for _, s := range []*sink{one, tree, under, both} {
		r.live(s)
	}
	r.add(a, ev("a"))
	r.add(b, ev("b"))
	r.events(both, "a", "b")
	r.events(one, "a")
	r.events(tree, "b")
	r.events(under, "a")
}

func TestReload(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	r.add(a, ev("1"))
	s := r.follow(acme, feed.Start{Beginning: true})
	r.events(s, "1")
	r.live(s)
	old := s.place()
	_, err := r.db.Store.RaiseGeneration(t.Context())
	r.ok(err)

	// One that is live hears of it, one that comes back too, and both go on.
	back := r.follow(acme, old)
	for _, s := range []*sink{s, back} {
		r.until(s, "a reload", func() bool { return s.reloads > 0 && s.cursor.Generation > old.Cursor.Generation })
	}
	r.add(a, ev("2"))
	r.events(s, "1", "2")
	r.events(back, "2")

	// A place that the log hasn't come to is from a lost future.
	future := *back.place().Cursor
	future.At = model.Position{N: future.At.N + 1_000_000_000}
	lost := r.follow(acme, feed.Start{Cursor: &future})
	r.until(lost, "a reload", func() bool { return lost.reloads == 1 })
}

// A database that shows that it was restored makes every reader start over, at
// each instance, without anybody's help.
func TestRestoreIsNoticed(t *testing.T) {
	r := newRig(t, feed.Options{})
	if r.db.Pool() == nil {
		t.Skip("only Postgres shows it")
	}
	other := r.another(feed.Options{})
	a := r.thread("acme")
	r.add(a, ev("1"))
	readers := map[*sink]*rig{r.follow(acme, feed.Start{}): r, other.follow(acme, feed.Start{}): other}
	for s, at := range readers {
		at.live(s)
	}
	r.db.Exec(t, `UPDATE feed SET database = 0`)
	for s, at := range readers {
		at.until(s, "it doesn't load its threads again", func() bool { return s.reloads > 0 })
	}
	r.add(a, ev("2"))
	for s, at := range readers {
		at.events(s, "2")
		at.until(s, "it did so more than once", func() bool { return s.reloads == 1 })
	}
}

func TestDeletedThread(t *testing.T) {
	r := newRig(t, feed.Options{})
	a, b := r.thread("acme"), r.thread("acme")
	named := r.follow(model.Selector{AnyOf: []model.Selector{{Thread: b}, {Tree: a}}}, feed.Start{})
	under := r.follow(acme, feed.Start{})
	r.live(named)
	r.live(under)
	r.ok(r.db.Store.Delete(t.Context(), a, false))
	r.feed.Heard(bus.Deleted)
	r.ends(named, model.ErrNotFound)
	r.add(b, ev("goes on"))
	r.events(under, "goes on")
	r.ends(r.follow(model.Selector{Thread: a}, feed.Start{}), model.ErrNotFound)
}

// What is kept in memory of a deleted thread goes too: on the instance that
// deleted it, and with the next poll on another that nobody told.
func TestDeletedThreadIsForgotten(t *testing.T) {
	r := newRig(t, feed.Options{})
	rigs := []*rig{r, r.another(feed.Options{})}
	gone, stays := r.thread("acme"), r.thread("acme")
	var readers []*sink
	var before []feed.Start
	for _, on := range rigs {
		s := on.follow(acme, feed.Start{})
		on.live(s)
		readers, before = append(readers, s), append(before, s.place())
	}
	r.add(gone, ev("gone"))
	r.add(stays, ev("stays"))
	for i, on := range rigs {
		s := readers[i]
		on.until(s, "all events", func() bool { return len(s.got) == 2 })
		on.early(gone, "k", 1, 0, "hi")
		on.early(stays, "k", 1, 0, "hi")
		on.until(s, "the text", func() bool { return s.texts[gone+"k"] == "hi" && s.texts[stays+"k"] == "hi" })
	}
	r.ok(r.db.Store.Delete(t.Context(), gone, false))
	r.feed.Heard(bus.Deleted)
	for i, on := range rigs {
		await.Until(t, fmt.Sprintf("instance %d to have only what stays", i), func() bool {
			on.early(gone, "k", 1, 2, "!") // its runner hasn't heard yet
			s := on.follow(acme, before[i])
			on.until(s, "the text", func() bool { return s.texts[stays+"k"] == "hi" })
			s.stop()
			on.ends(s, context.Canceled)
			return len(s.got) == 1 && s.got[0] == "stays" && s.texts[gone+"k"] == ""
		})
	}
}

// A piece can pass its check and come too late: its turn has ended meanwhile, or its
// thread was deleted. Nobody gets it, now or later.
func TestEarlyTextThatWasOvertaken(t *testing.T) {
	r := newRig(t, feed.Options{})
	a, b, gone := r.thread("acme"), r.thread("acme"), r.thread("acme")
	before := r.checked(a, "", "old", 1, 0, "late")
	// The log moves on, so that the feed begins after the place of that check.
	r.add(b, ev("meanwhile"))
	s := r.follow(acme, feed.Start{})
	r.live(s)
	// What ended before the feed began to follow the log, it hasn't seen.
	r.feed.Text(before)

	turn := r.turnOf(a)
	piece := func(step string) { r.feed.Text(r.checked(a, turn, step, 1, 0, "text")) }
	piece("known")
	r.until(s, "the text", func() bool { return s.texts[a+"known"] == "text" })
	late := []feed.Text{r.checked(a, turn, "known", 1, 0, "text"), r.checked(a, turn, "new", 1, 0, "text")}
	r.addTurn(a, turn, ev(model.EventTurnEnded))
	r.events(s, model.EventTurnEnded)
	for _, p := range late {
		r.feed.Text(p)
	}

	// The feed has nothing of this thread, so it can't know that it was there.
	last := r.checked(gone, "", "gone", 1, 0, "late")
	r.ok(r.db.Store.Delete(t.Context(), gone, false))
	r.feed.Heard(bus.Deleted)
	deletes := r.now().Deletes
	r.until(s, "the delete to be noticed", func() bool { return r.feed.Deletes() == deletes })
	r.feed.Text(last)

	// Text that comes in time still gets through, to those who are here and to
	// those who join.
	r.early(b, "k", 1, 0, "in time")
	joined := r.follow(acme, feed.Start{})
	for _, s := range []*sink{s, joined} {
		r.until(s, "the text", func() bool { return s.texts[b+"k"] == "in time" })
		s.mu.Lock()
		for k, text := range s.texts {
			if text != "" && k != b+"k" && (s == joined || k != a+"known") {
				t.Errorf("text %q of %s", text, k)
			}
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	if want := len("text" + "in time"); s.early != want {
		t.Errorf("the reader got %d bytes early; want %d", s.early, want)
	}
	s.mu.Unlock()
}

func TestEarlyText(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	k := a + "k"
	s := r.follow(acme, feed.Start{Beginning: true})
	r.live(s)
	text := func(s *sink, want string) {
		t.Helper()
		r.until(s, "text "+want, func() bool { return s.texts[k] == want })
	}
	r.early(a, "k", 1, 0, "Hel")
	text(s, "Hel")
	r.early(a, "k", 1, 3, "lo")
	r.early(a, "k", 1, 3, "lo") // twice
	text(s, "Hello")
	r.storeText(a, "k", 1, 0, "Hello")
	r.early(a, "k", 1, 5, ", wor")

	// One that joins in the middle has what is stored, what isn't, and the
	// rest.
	late := r.follow(model.Selector{Thread: a}, feed.Start{Beginning: true})
	text(late, "Hello, wor")
	r.early(a, "k", 1, 10, "ld")
	text(late, "Hello, world")
	text(s, "Hello, world")

	// A piece is lost. What comes after it waits for the log.
	r.early(a, "k", 1, 14, "?")
	r.storeText(a, "k", 1, 5, ", world!!")
	r.early(a, "k", 1, 15, "?")
	r.storeText(a, "k", 1, 14, "?")
	r.early(a, "k", 1, 16, " Yes")
	for _, s := range []*sink{s, late} {
		text(s, "Hello, world!!?? Yes")
	}

	// The step runs again. Text of the old attempt that comes late is void.
	r.early(a, "k", 2, 0, "By")
	r.early(a, "k", 1, 20, "...")
	r.addStep(a, "k", model.NewEvent{Type: model.EventStepRetried, Data: json.RawMessage(`{"attempt":2}`)})
	r.early(a, "k", 2, 2, "e")
	for _, s := range []*sink{s, late} {
		text(s, "Bye")
	}
}

// A reader that is slow loses early text and nothing that is stored, and
// doesn't hold others up.
func TestSlowReader(t *testing.T) {
	r := newRig(t, feed.Options{Queue: 8, Page: 5, Recent: 20})
	a := r.thread("acme")
	slow := newSink()
	slow.block = make(chan struct{})
	r.followWith(acme, feed.Start{}, slow)
	fast := r.follow(acme, feed.Start{})
	r.live(slow)
	r.live(fast)
	var want []string
	var all strings.Builder
	for i := range 60 {
		word := fmt.Sprintf("word %d ", i)
		r.early(a, "k", 1, int64(all.Len()), word)
		k := a + "k"
		all.WriteString(word)
		full := all.String()
		r.until(fast, "the fast reader, which the slow one must not hold up", func() bool { return fast.texts[k] == full })
		r.storeText(a, "k", 1, int64(all.Len()-len(word)), word)
		want = append(want, model.EventStepText)
	}
	r.events(fast, want...)
	close(slow.block)
	r.events(slow, want...)
	slow.mu.Lock()
	defer slow.mu.Unlock()
	if slow.texts[a+"k"] != all.String() {
		t.Errorf("the slow reader has %q", slow.texts[a+"k"])
	}
	if slow.early > all.Len()/2 {
		t.Errorf("the slow reader got %d of %d bytes early", slow.early, all.Len())
	}
}

// Many readers whose connections broke come back at once. Those that were
// not gone for long don't ask the database, and the others take turns.
func TestManyReadersComeBack(t *testing.T) {
	r := newRig(t, feed.Options{Recent: 50, CatchUps: 3, TenantCatchUps: 3, Page: 20})
	a := r.thread("acme")
	keep := r.follow(acme, feed.Start{Beginning: true})
	r.live(keep)
	start := keep.place()
	for i := range 40 {
		r.add(a, ev(fmt.Sprint(i)))
	}
	r.until(keep, "all events", func() bool { return len(keep.got) == 40 })
	recent := keep.place()
	reads := r.st.feeds.Load()
	comeBack := func(from feed.Start, n, want int) {
		t.Helper()
		var readers []*sink
		for range n {
			readers = append(readers, r.follow(acme, from))
		}
		for _, s := range readers {
			r.live(s)
			r.until(s, "all events", func() bool { return len(s.got) == want })
			s.stop()
		}
	}
	comeBack(recent, 200, 0)
	comeBack(start, 200, 40)
	if n := r.st.feeds.Load() - reads; n != 0 {
		t.Errorf("%d reads of the database for readers whose events are at hand", n)
	}
	for i := range 60 {
		r.add(a, ev(fmt.Sprint(i)))
	}
	r.until(keep, "all events", func() bool { return len(keep.got) == 100 })
	comeBack(start, 100, 100)
	if most := r.st.most.Load(); most > 3 {
		t.Errorf("%d reads at once; want at most 3", most)
	}
}

// However many readers of one tenant read the database, however slowly, those of
// another don't wait for them.
func TestTenantsTakeTurns(t *testing.T) {
	r := newRig(t, feed.Options{CatchUps: 2})
	r.add(r.thread("acme"), ev("a"))
	r.add(r.thread("other"), ev("b"))
	release := make(chan struct{})
	r.st.hold = func(sel model.Selector) {
		if sel.Under.Tenant() == "acme" {
			<-release
		}
	}
	r.st.held.Store(true)
	var many []*sink
	for range 50 {
		many = append(many, r.follow(acme, feed.Start{Beginning: true}))
	}
	r.until(many[0], "somebody to read", func() bool { return r.st.running.Load() > 0 })
	b := r.follow(model.Selector{Under: model.Scope{"other"}}, feed.Start{Beginning: true})
	r.live(b)
	r.until(b, "all events", func() bool { return len(b.got) == 1 })
	close(release)
	for _, s := range many {
		r.live(s)
		s.stop()
	}
}

// While the database can't be read, readers wait, and then go on.
func TestDatabaseOutage(t *testing.T) {
	r := newRig(t, feed.Options{})
	a := r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	r.st.broken.Store(true)
	r.add(a, ev("1"))
	r.fails()
	r.events(s)
	r.st.broken.Store(false)
	r.events(s, "1")
}

// What is kept in memory is a cache. While the store can't be read, nobody knows
// what was deleted since, so a reader who comes back gets an error and none of it.
func TestOutageServesNothingFromMemory(t *testing.T) {
	r := newRig(t, feed.Options{})
	gone := r.thread("acme")
	keep := r.follow(acme, feed.Start{})
	r.live(keep)
	before := keep.place()
	r.add(gone, ev("gone"))
	r.events(keep, "gone")

	r.st.broken.Store(true)
	r.ok(r.db.Store.Delete(t.Context(), gone, false))
	r.feed.Heard(bus.Deleted)
	r.fails()
	back := r.follow(acme, before)
	r.ends(back, model.ErrUnavailable)
	if len(back.got) > 0 {
		t.Fatalf("got %v from memory", back.got)
	}
	select {
	case err := <-keep.done: // it was there all along
		t.Fatalf("the live reader ended with %v", err)
	default:
	}

	// The log can be read again, and still nobody knows which threads are gone.
	r.st.threads.Store(true)
	r.st.broken.Store(false)
	other := r.thread("acme", "other")
	r.add(other, ev("stays"))
	r.events(keep, "gone", "stays")
	for range 3 {
		back = r.follow(acme, before)
		r.events(back, "stays")
		back.stop()
		r.ends(back, context.Canceled)
	}
	r.st.threads.Store(false)
	back = r.follow(acme, before)
	r.live(back)
	r.events(back, "stays")
}

// fails waits until two more reads of the log have failed.
func (r *rig) fails() {
	r.Helper()
	n := r.st.failed.Load()
	await.Until(r, "two reads to fail", func() bool { return r.st.failed.Load() >= n+2 })
}

// checkpoint waits for a checkpoint that comes after the call, and wants it to say
// live, or not to.
func (r *rig) checkpoint(s *sink, live bool) {
	r.Helper()
	s.mu.Lock()
	n := len(s.checks)
	s.mu.Unlock()
	r.until(s, "a checkpoint", func() bool { return len(s.checks) > n+1 })
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := s.checks[n+1]; got != live {
		r.Fatalf("a checkpoint says live %v; want %v", got, live)
	}
}

// A reader isn't told that it has everything while nobody can know that.
func TestLiveIsTrue(t *testing.T) {
	r := newRig(t, feed.Options{Checkpoint: 100 * time.Millisecond})
	a, b := r.thread("acme"), r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	r.checkpoint(s, true)
	r.st.broken.Store(true)
	r.fails()
	r.checkpoint(s, false)
	r.checkpoint(s, false)
	n := s.lives()
	r.st.broken.Store(false)
	r.until(s, "it to be live again", func() bool { return s.live > n })

	if r.db.Pool() == nil {
		return // no transaction holds others back
	}
	// One is open that could store an event before those that follow.
	began, end, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- r.db.Store.Fenced(t.Context(), r.leases[a], func(f store.Fenced) error {
			_, err := f.Append(t.Context(), "", "", ev("held"))
			close(began)
			select {
			case <-end:
			case <-t.Context().Done():
			}
			return err
		})
	}()
	<-began
	r.add(b, ev("stored"))
	waited := r.st.waited.Load()
	await.Until(t, "two reads that find the transaction open", func() bool { return r.st.waited.Load() >= waited+2 })
	r.checkpoint(s, false)
	late := r.follow(acme, feed.Start{}) // it isn't told either
	r.checkpoint(late, false)
	n = s.lives()
	close(end)
	r.ok(<-done)
	r.events(s, "held", "stored")
	r.until(s, "it to be live again", func() bool { return s.live > n })
	r.live(late)
}

func TestTreeNeedsItsRoot(t *testing.T) {
	r := newRig(t, feed.Options{})
	root := r.thread("acme")
	child := r.thread("acme")
	r.db.Exec(t, `UPDATE threads SET root_id = $1, parent_id = $1, spawn_key = 'k', depth = 2 WHERE id = $2`, root, child)
	err := r.feed.Follow(t.Context(), model.Selector{Tree: child}, feed.Start{}, newSink())
	var fix *model.FixError
	if !errors.Is(err, model.ErrInvalid) || !errors.As(err, &fix) || !strings.Contains(fix.Fix, "root") {
		t.Fatalf("got %v; want an error that says to name the root", err)
	}
	// The root can be outside of what the caller may read.
	if strings.Contains(err.Error()+fix.Fix, root) {
		t.Errorf("%v (%s) tells the id of the root", err, fix.Fix)
	}
}
