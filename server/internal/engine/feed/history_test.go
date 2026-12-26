package feed_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// restorable is a store whose database can get another history. Its reads say so,
// as those of the real ones do, until somebody writes it down.
type restorable struct {
	store.Store
	untracked bool

	mu      sync.Mutex
	changed *store.HistoryChanged // what reads return instead of a page
	forever bool                  // also after it was noted
	notes   int                   // calls of NoteHistory
	raises  int
	hold    chan struct{} // if set, NoteHistory waits for it
	wrong   int           // how many calls of Tail still panic
	gate    chan struct{} // if set, Tail waits for it
	waits   int           // how many calls of Tail did
}

func (s *restorable) read(real func() (store.Page, error)) (store.Page, error) {
	s.mu.Lock()
	c := s.changed
	s.mu.Unlock()
	if c != nil {
		return store.Page{}, c
	}
	return real()
}

func (s *restorable) Tail(ctx context.Context, after model.Position, limit int) (store.Page, error) {
	s.mu.Lock()
	wrong := s.wrong > 0
	if wrong {
		s.wrong--
	}
	gate := s.gate
	if gate != nil {
		s.waits++
	}
	s.mu.Unlock()
	if gate != nil {
		<-gate
	}
	if wrong {
		panic("a mistake of the test")
	}
	return s.read(func() (store.Page, error) { return s.Store.Tail(ctx, after, limit) })
}

func (s *restorable) Feed(ctx context.Context, sel model.Selector, after model.Position, limit int) (store.Page, error) {
	return s.read(func() (store.Page, error) { return s.Store.Feed(ctx, sel, after, limit) })
}

func (s *restorable) History(context.Context) (store.History, bool, error) {
	return store.History{Table: 1}, !s.untracked, nil
}

func (s *restorable) NoteHistory(ctx context.Context, c *store.HistoryChanged) (bool, error) {
	s.mu.Lock()
	s.notes++
	hold := s.hold
	s.mu.Unlock()
	if hold != nil {
		<-hold
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.changed != c || s.forever:
		return false, nil
	case c.Moved:
		noted := *c
		noted.Noted = true
		s.changed = &noted
		return false, nil
	}
	if _, err := s.RaiseGeneration(ctx); err != nil {
		return false, err
	}
	s.changed = nil
	s.raises++
	return true, nil
}

func (s *restorable) set(c *store.HistoryChanged) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changed = c
}

func (s *restorable) noted() (notes, raises int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notes, s.raises
}

// lines is a log that a test can read.
type lines struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lines) count(what string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), what)
}

func newRestorable(t *testing.T, st *restorable) (*rig, *lines) {
	log := &lines{}
	db := dbtest.Open(t)
	st.Store = db.Store
	r := &rig{T: t, db: db, st: &spy{Store: st}, leases: map[string]model.Lease{}}
	r.run(feed.Options{Logger: slog.New(slog.NewTextHandler(log, nil))})
	return r, log
}

// When the database was restored, whoever reads it first has that written down, and
// until then nobody gets anything, also not what is still in memory.
func TestHistoryIsNotedOnce(t *testing.T) {
	st := &restorable{hold: make(chan struct{})}
	r, log := newRestorable(t, st)
	a := r.thread("acme")
	r.add(a, ev("1"))
	s := r.follow(acme, feed.Start{Beginning: true})
	r.events(s, "1")
	r.live(s)

	st.set(&store.HistoryChanged{Generation: s.place().Cursor.Generation, Was: store.History{Table: 1}, Is: store.History{Table: 2}})
	notes := func(n int) func() bool {
		return func() bool { got, _ := st.noted(); return got >= n }
	}
	await.Until(r, "the feed to have it written down", notes(1))
	// The feed waits for the store now. One who comes back has to ask it as well.
	back := r.follow(acme, s.place())
	await.Until(r, "no reader to be served from memory", notes(2))
	close(st.hold)
	for _, s := range []*sink{s, back} {
		r.until(s, "a reload", func() bool { return s.reloads > 0 })
	}
	r.add(a, ev("2"))
	r.events(s, "1", "2")
	// One who comes back before the feed has the new generation can hear it twice.
	r.until(s, "it to reload once", func() bool { return s.reloads == 1 })
	if notes, raises := st.noted(); notes != 2 || raises != 1 {
		t.Errorf("noted by %d and raised by %d; want 2 and 1", notes, raises)
	}
	if n := log.count("the store generation was raised"); n != 1 {
		t.Errorf("%d lines in the log about it; want 1", n)
	}
}

// A log that comes from another cluster is noted once, and then everyone is told
// what to do, until somebody does it.
func TestMovedLogIsNotedOnce(t *testing.T) {
	st := &restorable{}
	r, log := newRestorable(t, st)
	a := r.thread("acme")
	s := r.follow(acme, feed.Start{})
	r.live(s)
	st.set(&store.HistoryChanged{Generation: s.place().Cursor.Generation, Moved: true})
	await.Until(r, "somebody to note it", func() bool { notes, _ := st.noted(); return notes > 0 })
	for range 3 {
		var fix *model.FixError
		if err := <-r.follow(acme, feed.Start{}).done; !errors.As(err, &fix) || !strings.Contains(fix.Fix, "generation raise") {
			t.Errorf("a reader gets %v; want to hear what to do", err)
		}
	}
	await.Until(r, "the log to say what to do", func() bool { return log.count("botcore generation raise") > 1 })
	if notes, raises := st.noted(); notes != 1 || raises != 0 {
		t.Errorf("noted %d times, raised %d times; want 1 and 0", notes, raises)
	}

	_, err := st.RaiseGeneration(t.Context())
	r.ok(err)
	st.set(nil)
	r.until(s, "a reload", func() bool { return s.reloads == 1 })
	r.add(a, ev("later"))
	r.events(s, "later")
}

// A history that is another one at every look ends as an outage, and not in reads
// without an end.
func TestHistoryThatChangesAgainAndAgain(t *testing.T) {
	st := &restorable{forever: true}
	r, _ := newRestorable(t, st)
	st.set(&store.HistoryChanged{})
	r.ends(r.follow(acme, feed.Start{}), model.ErrUnavailable)
	if notes, _ := st.noted(); notes != 4 {
		t.Errorf("noted %d times; want 4 between five reads", notes)
	}
}

func TestUntrackedHistoryIsLogged(t *testing.T) {
	for _, untracked := range []bool{false, true} {
		st := &restorable{untracked: untracked}
		r, log := newRestorable(t, st)
		if untracked {
			await.Until(r, "something in the log", func() bool { return log.count("all that would show a restore") > 0 })
		}
		r.live(r.follow(acme, feed.Start{}))
		if n := log.count("doesn't tell"); n != 0 != untracked || n > 1 {
			t.Errorf("untracked %v: %d lines", untracked, n)
		}
	}
}

// A read that failed by a mistake costs the readers nothing.
func TestMistakeInARead(t *testing.T) {
	st := &restorable{}
	r, log := newRestorable(t, st)
	a := r.thread("acme")
	r.add(a, ev("1"))
	s := r.follow(acme, feed.Start{Beginning: true})
	r.events(s, "1")
	r.live(s)
	st.mu.Lock()
	st.wrong = 1
	st.mu.Unlock()
	await.Until(r, "the mistake", func() bool { return log.count("a mistake in botcore was caught") == 1 })
	r.add(a, ev("2"))
	r.until(s, "the next event", func() bool { return s.reloads > 0 || len(s.got) > 1 })
	r.notReloaded(s)
	r.events(s, "1", "2")
}

func (r *rig) notReloaded(s *sink) {
	r.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reloads != 0 {
		r.Fatalf("%d reloads after the events %q; want none", s.reloads, s.got)
	}
}

// A mistake in the middle of a page leaves some of its events with the readers and
// some not. They read on after what they have: each event comes once and in order.
func TestMistakeInTheMiddleOfAPage(t *testing.T) {
	st := &restorable{}
	r, log := newRestorable(t, st)
	a, b := r.thread("acme"), r.thread("acme")
	r.add(a, ev("1"))
	readers := []*sink{r.follow(acme, feed.Start{Beginning: true}), r.follow(acme, feed.Start{Beginning: true})}
	for _, s := range readers {
		r.events(s, "1")
		r.live(s)
	}
	gate := make(chan struct{})
	st.mu.Lock()
	st.gate = gate
	st.mu.Unlock()
	await.Until(r, "the feed to wait before its next read", func() bool { st.mu.Lock(); defer st.mu.Unlock(); return st.waits > 0 })
	stop := r.feed.Stumble(b)
	r.add(a, ev("2"))
	r.add(b, ev("3"))
	r.add(a, ev("4"))
	st.mu.Lock()
	st.gate = nil
	st.mu.Unlock()
	close(gate)
	await.Until(r, "the mistake", func() bool { return log.count("a mistake in botcore was caught") > 0 })
	stop()
	r.add(b, ev("5"))
	for _, s := range readers {
		r.until(s, "the last event", func() bool { return s.reloads > 0 || len(s.got) > 4 })
		r.notReloaded(s)
		r.events(s, "1", "2", "3", "4", "5")
	}
}

// If the feed fails again at having its readers start over, a reader that wakes
// meanwhile doesn't take the end of the log for its place.
func TestMistakeWhenReadersStartOver(t *testing.T) {
	st := &restorable{}
	r, log := newRestorable(t, st)
	a, b := r.thread("acme"), r.thread("acme")
	r.add(a, ev("1"))
	s := r.follow(acme, feed.Start{Beginning: true})
	r.events(s, "1")
	r.live(s)
	inPage, inReload := r.feed.Stumble(b), r.feed.StumbleAtReload()
	r.add(b, ev("2"))
	await.Until(r, "both mistakes", func() bool { return log.count("a mistake in botcore was caught") > 1 })
	r.early(a, "s", 1, 0, "text") // which wakes the reader
	r.until(s, "the early text", func() bool { return s.early > 0 })
	inPage()
	inReload()
	r.add(a, ev("3"))
	r.until(s, "the last event", func() bool { return s.reloads > 0 || slices.Contains(s.got, "3") })
	r.notReloaded(s)
	r.events(s, "1", "2", "3")
}
