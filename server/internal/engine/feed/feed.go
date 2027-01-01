// Package feed sends the log to live readers. One goroutine reads what is new
// for all of them, when the bus says so and at every poll interval. It gives
// each reader what its selector covers. A reader that is behind, because it
// starts from an old cursor or is too slow, reads the database on its own until
// it has caught up. So a reader misses no stored event, however slow it is.
//
// Early text goes by a shorter way, from the runner's call to the readers of the
// same instance, and is only kept for as long as it isn't stored. A reader at
// another instance, or who can't take it in time, gets the same text from the log.
package feed

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Sink takes what a reader gets. The frontend that holds the reader's stream
// implements it. A call may block for as long as the reader is slow. An error
// ends the subscription.
type Sink interface {
	// Event is a stored event. cursor is the reader's place after it.
	Event(e model.Event, cursor model.Cursor) error
	// Text is text that isn't stored yet, and may be missing.
	Text(t model.EarlyText) error
	// Checkpoint only moves the cursor. live says that the reader has
	// everything that was stored so far. It is false while that isn't known,
	// because the store can't be read or a transaction holds events back.
	Checkpoint(cursor model.Cursor, live bool) error
	// Reload says that the reader's cursor means nothing any more. What
	// follows is after the new one.
	Reload(cursor model.Cursor) error
}

// Start is where a reader begins: after Cursor, or without one at the end of
// the log, or with Beginning at its first event.
type Start struct {
	Cursor    *model.Cursor
	Beginning bool
	// Tenant is whom the reader counts for when it has to read the database.
	// Empty is the tenant of what it follows.
	Tenant string
}

// Options configure a Feed. All of them are needed, but for those that say otherwise.
type Options struct {
	// Poll is how often to look for events without being told.
	Poll time.Duration
	// Checkpoint is how long a reader may hear nothing.
	Checkpoint time.Duration
	// Page is how many events one read of the database looks at.
	Page int
	// Recent is how many events are kept for readers who come back.
	Recent int
	// Queue is how many events may wait for one reader.
	Queue int
	// CatchUps is how many reads of the database for single readers may run at
	// once. If it is 0, the store says how many it has room for.
	CatchUps int
	// TenantCatchUps is how many of them may be for one tenant. 0 means half of
	// them, rounded up.
	TenantCatchUps int
	Logger         *slog.Logger
	// Listen tells the bus what the readers here need the early text of, as
	// bus.Bus.Want does. Without it, they get that of this instance only.
	Listen func(bus.Need) (release func(), ready <-chan struct{})
	// Tracer is off if it is nil.
	Tracer *telemetry.Tracer
	// Metrics is off if it is nil.
	Metrics *telemetry.Metrics
}

const (
	// readGap is the least time between two reads of what is new.
	readGap = 10 * time.Millisecond
	// staleAfter and two poll intervals are how old the last read may be for a
	// reader to be told that it has everything, or to be served from memory.
	staleAfter = 2 * time.Second
	// stalledAfter is when such a transaction is worth a line in the log.
	stalledAfter = 10 * time.Second
	// linger is how long the feed goes on being read without any reader, so
	// that readers whose connection broke don't all start from the database.
	linger = 30 * time.Second
	// textGap is the least time between two rounds of early text to a reader.
	textGap = 20 * time.Millisecond
	// maxText is how many bytes of early text are kept for one step.
	maxText = 256 << 10
	// queueBytes is how much data may wait for one reader.
	queueBytes = 8 << 20
	// recentBytes is how much data is kept for readers who come back.
	recentBytes = 32 << 20
)

var (
	// afterFailure is how long the next read of the log waits after one that failed.
	afterFailure = pace.Backoff{First: readGap, Most: 5 * time.Second, Jitter: true}
	// heldUp is the time between two looks at whether a transaction that holds the
	// feed up has ended.
	heldUp = pace.Backoff{First: readGap, Most: 200 * time.Millisecond}
)

// Feed serves the readers of one instance.
type Feed struct {
	st  store.Store
	o   Options
	log *slog.Logger

	// following counts the live readers by the tenants of what they follow. It
	// has a lock of its own, because every commit asks.
	following struct {
		sync.Mutex
		tenants map[string]int
	}
	// unread is when the last wake-up for stored events came. Until a read that
	// began after it, what is in memory is not all that there is.
	unread atomic.Pointer[time.Time]

	news    pace.Nudge // something was stored
	deleted pace.Nudge // a thread was deleted
	started pace.Nudge // the first reader is here
	turns   *turns     // for reads of single readers
	count   counts

	mu sync.Mutex
	// active says that the fields below follow the log. from is the place
	// before the first event of recent, and to is how far the log was read.
	active     bool
	generation int64
	from, to   model.Position
	recent     []*item
	bytes      int // of recent
	emptySince time.Time
	readers    index
	texts      map[stepKey]*step
	swept      time.Time
	// stored is how far to has to come until the readers have everything that
	// was stored at the last read.
	stored model.Position
	// confirmed is when the last read began, if it showed that what is kept here
	// is still in the store: it has the same generation, and threads that are
	// gone were dropped. It is zero if that read failed or there was none.
	confirmed time.Time
	// deletes is the store's count when threads that are gone were last dropped
	// from here, or -1 if they never were since the feed began to follow the log.
	// gone are those threads, for as long as it helps to know them by name.
	deletes int64
	gone    map[string]time.Time
	// ended are the turns whose end was read, for as long.
	ended map[string]time.Time
	// floor is the place in the log before which the feed can't tell any more what
	// happened: where it began to follow the log, or where it was when it last let
	// go of a turn's end, a thread that went or a step. deletes says the same of
	// deletes: of those up to it, the feed knows only the threads that it kept
	// something of then, and below 0 it knows of none. Text uses both.
	floor  model.Position
	serial uint64

	// halfway says that a read of the next page didn't get to its end. Only follow
	// uses it.
	halfway bool
}

// item is an event, read once for all readers.
type item struct {
	store.Fed
	text *stored
	came time.Time // when it was given to the readers who were live
}

// stored is what a "step.text" or "step.retried" event says about the text of
// its step: up to end it is in the log.
type stored struct {
	attempt int
	end     int64
}

type stepKey struct{ thread, turn, step string }

// step is the text of a running step that isn't in the log yet, as far as it is
// known here.
type step struct {
	stepKey
	attempt int
	start   int64
	buf     []byte
	scope   model.Scope
	root    string
	used    time.Time
}

func (s *step) end() int64 { return s.start + int64(len(s.buf)) }

// New checks the options. Nothing is read until Run.
func New(st store.Store, o Options) (*Feed, error) {
	if err := cmp.Or(config.Need("the poll interval", o.Poll), config.Need("the time that a reader may hear nothing", o.Checkpoint),
		config.Need("the number of events of one read", o.Page), config.Need("the number of events that are kept", o.Recent),
		config.Need("the number of events that may wait for a reader", o.Queue)); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		return nil, errors.New("the feed needs a logger")
	}
	o.CatchUps = max(st.CatchUps(o.CatchUps), 1)
	if o.TenantCatchUps <= 0 {
		o.TenantCatchUps = (o.CatchUps + 1) / 2
	}
	if o.Listen == nil {
		done := make(chan struct{})
		close(done)
		o.Listen = func(bus.Need) (func(), <-chan struct{}) { return func() {}, done }
	}
	f := &Feed{st: st, o: o, log: o.Logger, news: pace.NewNudge(), deleted: pace.NewNudge(),
		started: pace.NewNudge(), turns: newTurns(o.CatchUps, o.TenantCatchUps), readers: newIndex(), texts: map[stepKey]*step{}, gone: map[string]time.Time{}, ended: map[string]time.Time{}}
	f.following.tenants = map[string]int{}
	return f, nil
}

// follows reports whether a live reader follows something of one of the tenants.
// Without any tenant it could be any.
func (f *Feed) follows(tenants []string) bool {
	if len(tenants) == 0 {
		return true
	}
	f.following.Lock()
	defer f.following.Unlock()
	for _, t := range tenants {
		if f.following.tenants[t] > 0 {
			return true
		}
	}
	return false
}

// listen has the instance listen for what a live reader needs, and stop when the
// returned function is called.
func (f *Feed) listen(r *reader) (stop func()) {
	tenants := slices.Clone(r.need.Tenants)
	for _, root := range r.need.Roots {
		if !slices.Contains(tenants, root.Tenant) {
			tenants = append(tenants, root.Tenant)
		}
	}
	f.following.Lock()
	for _, t := range tenants {
		f.following.tenants[t]++
	}
	f.following.Unlock()
	release, ready := f.o.Listen(r.need)
	r.listens = ready
	return func() {
		release()
		f.following.Lock()
		defer f.following.Unlock()
		for _, t := range tenants {
			if f.following.tenants[t]--; f.following.tenants[t] == 0 {
				delete(f.following.tenants, t)
			}
		}
	}
}

// Heard takes a message of the bus. It is only a reason to look at the store.
// tenants are those that events were stored for, if the message says so. For
// tenants without a reader here, the next look can wait for the poll.
func (f *Feed) Heard(k bus.Kind, tenants ...string) {
	if k.Has(bus.Stored) {
		// First the note and then the look at who reads: a reader that comes at
		// this moment is counted, or finds the note.
		now := time.Now()
		f.unread.Store(&now)
	}
	if k.Has(bus.Deleted) || k.Has(bus.Stored) && f.follows(tenants) {
		f.news.Poke()
	}
	if k.Has(bus.Deleted) {
		f.deleted.Poke()
	}
}

// Run reads the log for the readers until ctx ends.
func (f *Feed) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { f.watchDeleted(ctx) })
	wg.Go(func() { f.askHistory(ctx) })
	for ctx.Err() == nil {
		f.mu.Lock()
		active := f.active
		f.mu.Unlock()
		if active {
			f.follow(ctx)
			continue
		}
		select {
		case <-ctx.Done():
		case <-f.started.C():
		}
	}
}

// follow reads what is new until there is no reader any more.
func (f *Feed) follow(ctx context.Context) {
	var failures int
	var waits int // looks since an open transaction began to hold the feed up
	var stalled, warned time.Time
	var at model.Position
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-f.news.C():
		}
		if !f.wanted() {
			return
		}
		var p store.Page
		err := pace.Caught(f.log, "reading the log for all readers", func() (err error) { p, err = f.next(ctx); return err })
		if f.halfway {
			f.doubt()
		}
		if ctx.Err() != nil {
			return
		}
		next := f.o.Poll
		switch {
		case err != nil:
			f.failed("feed: reading the log for all readers", err)
			failures++
			next = afterFailure.After(failures)
		case p.More:
			failures, waits, next = 0, 0, 0
		case p.Waiting():
			failures = 0
			waits++
			now := time.Now()
			if stalled.IsZero() || at != p.End {
				// What held it up has ended, and now it is another one.
				stalled, at, waits = now, p.End, 1
			} else if now.Sub(stalled) > stalledAfter && now.Sub(warned) > time.Minute {
				warned = now
				f.log.Warn("feed: a transaction that has been open for a while holds up stored events for all live readers; "+
					"it stores events itself, and pg_locks shows it as a holder of an advisory lock whose classid is 1651471459", "for", now.Sub(stalled).Round(time.Second))
			}
			next = min(heldUp.After(waits), f.o.Poll)
		default:
			failures, waits, stalled = 0, 0, time.Time{}
		}
		if !p.More || err != nil {
			// News that comes within the gap shares the next read. After a
			// failure, news doesn't make it come sooner.
			gap := readGap
			if err != nil {
				gap = next
			}
			pace.Sleep(ctx, gap)
			next -= gap
		}
		timer.Reset(max(next, 0))
	}
}

// noted reads a page. If the read finds that the database has another history than
// the one that its generation belongs to, noted has the store write that down, tells
// the operator, and reads again. It is the only place that does, so that reads of
// the log write nothing. Of several instances one raises the generation, and the
// others read the new one. Until then nobody gets anything, also not from memory.
func (f *Feed) noted(ctx context.Context, read func() (store.Page, error)) (store.Page, error) {
	for try := 1; ; try++ {
		p, err := read()
		var c *store.HistoryChanged
		if !errors.As(err, &c) {
			return p, err
		}
		f.doubt()
		if try == 5 {
			return store.Page{}, fmt.Errorf("%w: %w, again and again", model.ErrUnavailable, err)
		}
		raised := false
		if !c.Noted {
			if raised, err = f.st.NoteHistory(ctx, c); err != nil {
				return store.Page{}, err
			}
		}
		if c.Moved {
			return store.Page{}, &model.FixError{Err: c, Fix: "run \"botcore generation raise\" on this database once"}
		}
		if raised {
			f.o.Metrics.GenerationRaised(ctx)
			f.log.Warn("feed: the database was restored or its server had to recover, so the store generation was raised "+
				"and live readers load their threads again", "old_generation", c.Generation, "history", fmt.Sprintf("from (%s) to (%s)", c.Was, c.Is))
		}
	}
}

// askHistory tells the operator, once, if the database can't show every restore.
func (f *Feed) askHistory(ctx context.Context) {
	for ctx.Err() == nil {
		asking, cancel := store.Within(ctx)
		var tracked bool
		err := pace.Caught(f.log, "asking whether the database can show a restore", func() (err error) {
			_, tracked, err = f.st.History(asking)
			return err
		})
		cancel()
		if err != nil {
			pace.Sleep(ctx, f.o.Checkpoint) // the reads of the log say what is wrong
			continue
		}
		if !tracked {
			f.log.Warn("feed: this database doesn't tell all that would show a restore, so botcore may not notice one, or a promoted standby; " +
				"run \"botcore generation raise\" after one")
		}
		return
	}
}

func (f *Feed) failed(what string, err error) {
	var fix *model.FixError
	if errors.As(err, &fix) {
		f.log.Error(what, "err", err, "fix", fix.Fix)
		return
	}
	f.log.Error(what, "err", err)
}

// wanted reports whether anybody reads, or did a moment ago. If not, it lets go
// of everything.
func (f *Feed) wanted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readers.len() > 0 || time.Since(f.emptySince) < linger {
		return true
	}
	f.active, f.recent, f.bytes = false, nil, 0
	f.texts, f.gone, f.ended = map[stepKey]*step{}, map[string]time.Time{}, map[string]time.Time{}
	return false
}

// next reads the next page, gives it to the readers, and lets go of threads
// that were deleted.
func (f *Feed) next(ctx context.Context) (store.Page, error) {
	if f.halfway {
		// Nobody knows which readers have the events of that read. Each reads on in
		// the database, from the last one that it was sent.
		if err := f.reload(ctx); err != nil {
			return store.Page{}, err
		}
	}
	f.halfway = true
	p, err := f.nextWhole(ctx)
	f.halfway = false
	return p, err
}

func (f *Feed) nextWhole(ctx context.Context) (store.Page, error) {
	began := time.Now()
	p, err := f.advance(ctx, began)
	if err != nil || p.Generation == 0 {
		return p, err // or it began a new generation
	}
	f.mu.Lock()
	same := f.confirmed.Equal(began)
	f.mu.Unlock()
	if same {
		return p, nil
	}
	f.deleted.Poke() // the bus may have said nothing
	return p, f.forget(ctx, p.Deletes, began)
}

// fresh reports whether what is kept in memory may be served. It is a cache, and
// while the store can't be read nobody knows what was deleted since, or whether
// this is still the same store. f is locked.
func (f *Feed) fresh() bool {
	return !f.confirmed.IsZero() && time.Since(f.confirmed) <= 2*f.o.Poll+staleAfter
}

// behind reports whether something was stored that no read has looked for yet:
// a wake-up came after the last read began, and maybe nobody read because no
// reader here follows its tenants. A reader that comes now hears that it has
// everything only after a read that began later. f is locked.
func (f *Feed) behind() bool {
	unread := f.unread.Load()
	return unread != nil && !f.confirmed.After(*unread)
}

// confirm notes a read that vouches for what is kept, and tells the readers who
// wait for one. f is locked.
func (f *Feed) confirm(began time.Time) {
	f.confirmed = began
	f.readers.each(func(r *reader) {
		if !r.unread.IsZero() && began.After(r.unread) {
			r.unread = time.Time{}
		}
		if r.textless {
			r.textless = false
			f.offerTexts(r)
		}
		if r.waits {
			r.signal.Poke()
		}
	})
}

// doubt keeps what is in memory from being served until the next read that
// confirms it.
func (f *Feed) doubt() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confirmed = time.Time{}
}

// current reports whether a reader who has everything up to f.to has all that
// was stored so far, as far as the last read tells. goal is what "so far" means:
// it is set by the first call that can tell, and a reader keeps it until it is
// reached, because with many writers there is always something newer. f is
// locked.
func (f *Feed) current(goal **model.Position) bool {
	if !f.fresh() {
		*goal = nil
		return false
	}
	if *goal == nil {
		at := f.stored
		*goal = &at
	}
	return !f.to.Before(**goal)
}

// locked runs fn with f locked.
func (f *Feed) locked(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// threadsKept has the threads that something is kept of, or waits for a reader.
func (f *Feed) threadsKept() map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	kept := map[string]bool{}
	for _, it := range f.recent {
		kept[it.ThreadID] = true
	}
	for k := range f.texts {
		kept[k.thread] = true
	}
	f.readers.each(func(r *reader) {
		for _, it := range r.queue {
			kept[it.ThreadID] = true
		}
	})
	return kept
}

// forget drops what is kept of threads that are gone, and what waits for a
// reader. deletes is the store's count from before, as the read said that began
// at began.
func (f *Feed) forget(ctx context.Context, deletes int64, began time.Time) error {
	kept := f.threadsKept()
	gone, err := f.missing(ctx, slices.Collect(maps.Keys(kept)))
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = deletes
	defer f.confirm(began)
	// Nobody asked about the threads whose first text came meanwhile.
	maps.DeleteFunc(f.texts, func(k stepKey, _ *step) bool { return !kept[k.thread] })
	if len(gone) == 0 {
		return nil
	}
	now := time.Now()
	for _, id := range gone {
		f.gone[id] = now
	}
	// drop leaves out the events of threads that are gone, and counts the bytes
	// of the others.
	drop := func(items []*item) ([]*item, int) {
		bytes := 0
		items = slices.DeleteFunc(items, func(it *item) bool {
			_, ok := f.gone[it.ThreadID]
			if !ok {
				bytes += len(it.Data)
			}
			return ok
		})
		return items, bytes
	}
	f.recent, f.bytes = drop(f.recent)
	f.readers.each(func(r *reader) { r.queue, r.bytes = drop(r.queue) })
	maps.DeleteFunc(f.texts, func(k stepKey, _ *step) bool { _, ok := f.gone[k.thread]; return ok })
	return nil
}

// missing returns those of the threads that aren't there.
func (f *Feed) missing(ctx context.Context, ids []string) ([]string, error) {
	var gone []string
	for some := range slices.Chunk(ids, 1000) {
		asking, cancel := store.Within(ctx)
		threads, err := f.st.Threads(asking, some)
		cancel()
		if err != nil {
			return gone, err
		}
		there := map[string]bool{}
		for _, th := range threads {
			there[th.ID] = true
		}
		for _, id := range some {
			if !there[id] {
				gone = append(gone, id)
			}
		}
	}
	return gone, nil
}

func (f *Feed) advance(ctx context.Context, began time.Time) (store.Page, error) {
	f.mu.Lock()
	after, generation := f.to, f.generation
	f.mu.Unlock()
	p, err := f.tail(ctx, after)
	if err != nil {
		f.doubt()
		return p, err
	}
	if p.Generation != generation {
		f.doubt()
		return store.Page{More: true}, f.reload(ctx) // read again at once
	}
	items := make([]*item, len(p.Events))
	for i, e := range p.Events {
		items[i] = newItem(e)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	came := time.Now()
	for _, it := range items {
		it.came = came
		f.settle(it)
		f.readers.matching(&f.serial, it.ThreadID, it.Root, it.Scope, func(r *reader) { r.push(it, f.o.Queue) })
	}
	f.recent = append(f.recent, items...)
	drop := 0
	for _, it := range items {
		f.bytes += len(it.Data)
	}
	for drop < len(f.recent) && (len(f.recent)-drop > f.o.Recent || f.bytes > recentBytes) {
		f.bytes -= len(f.recent[drop].Data)
		f.from = f.recent[drop].At
		drop++
	}
	if drop > 0 {
		f.recent = append([]*item(nil), f.recent[drop:]...)
	}
	if f.to.Before(p.To) {
		f.to = p.To
	}
	f.stored = p.Stored
	if f.deletes == p.Deletes {
		f.confirm(began)
	} else {
		f.confirmed = time.Time{} // until the threads that are gone are dropped
	}
	f.sweepTexts()
	return p, nil
}

// tail reads the next page for all readers, under its span.
func (f *Feed) tail(ctx context.Context, after model.Position) (p store.Page, err error) {
	_, span := f.o.Tracer.Background(ctx, telemetry.SpanFeedRead, telemetry.Attrs{})
	err = pace.ErrCaught // what it is if the store panics
	defer func() { read(span, p, err) }()
	asking, cancel := store.Within(ctx)
	defer cancel()
	f.o.Metrics.FeedRead(ctx, telemetry.ReadShared)
	return f.noted(asking, func() (store.Page, error) { return f.st.Tail(asking, after, f.o.Page) })
}

// reload starts over at the end of the log. In a new generation all readers start over
// too. In the same one, what they have is right, and each reads on after it.
func (f *Feed) reload(ctx context.Context) error {
	asking, cancel := store.Within(ctx)
	p, err := f.noted(asking, func() (store.Page, error) { return f.st.Tail(asking, model.Position{}, 0) })
	cancel()
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	why := errReload
	if p.Generation == f.generation {
		why = errBehind
	}
	// They leave before the feed's place moves. One that stayed would take the new place
	// for its own, and miss what lies between.
	f.readers.each(func(r *reader) { r.leave(why) })
	f.generation, f.from, f.to, f.recent, f.bytes, f.texts = p.Generation, p.End, p.End, nil, 0, map[stepKey]*step{}
	// It kept nothing of the turns that ended and the threads that went so far.
	f.floor, f.deletes = p.End, -1
	f.confirmed = time.Time{} // until the next read
	return nil
}

func newItem(e store.Fed) *item {
	it := &item{Fed: e}
	if e.Type == model.EventStepText || e.Type == model.EventStepRetried {
		var d struct {
			Attempt int    `json:"attempt"`
			Offset  int64  `json:"offset"`
			Text    string `json:"text"`
		}
		if json.Unmarshal(e.Data, &d) == nil {
			it.text = &stored{attempt: d.Attempt, end: d.Offset + int64(len(d.Text))}
		}
	}
	return it
}

// watchDeleted ends the subscriptions that name a thread that is gone.
func (f *Feed) watchDeleted(ctx context.Context) {
	pace.Poller{Every: f.o.Checkpoint, Nudge: f.deleted, Log: f.log, Doing: "looking for deleted threads"}.Run(ctx, func(ctx context.Context) (bool, error) {
		var ids []string
		f.locked(func() { ids = f.readers.named() })
		gone, err := f.missing(ctx, ids)
		if err != nil && ctx.Err() == nil {
			f.failed("feed: looking for deleted threads", err)
		}
		f.locked(func() {
			for _, id := range gone {
				f.readers.naming(id, func(r *reader) { r.leave(model.NoThread(id)) })
			}
		})
		pace.Sleep(ctx, 10*readGap) // deletions come in crowds
		return false, err
	})
}
