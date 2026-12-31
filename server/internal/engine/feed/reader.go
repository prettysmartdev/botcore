package feed

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Why a reader leaves the live feed, besides its end.
var (
	errBehind = errors.New("the reader is behind")
	errReload = errors.New("the store has a new generation")
)

// reader is one subscription while it is live. The feed's lock guards it.
type reader struct {
	sel    model.Selector
	signal pace.Nudge
	mark   uint64
	after  model.Position // what the reader has already when it joins
	queue  []*item
	bytes  int
	// dirty are the steps with new early text, and has is how far the reader
	// has the text of each step.
	dirty map[*step]struct{}
	has   map[stepKey]stored
	// waits says that the reader hasn't been told yet that it has everything,
	// and goal is what that means.
	waits bool
	goal  *model.Position
	// textless says that the reader joined while nobody knew whether the threads
	// of the early text at hand are still there. It gets that text when they are.
	textless bool
	left     error // why it isn't live any more
	joined   time.Time
	// need is what the instance has to hear from the others for this reader's early
	// text. listens is closed when it does, or can't for now, and is nil once the
	// reader has noticed.
	need    bus.Need
	listens <-chan struct{}
	// unread is when the reader found that the feed was behind what was stored,
	// until a read that began after it.
	unread  time.Time
	dropped int // steps whose text it didn't get because it was behind
}

func (r *reader) push(it *item, most int) {
	if r.left != nil || !r.after.Before(it.At) {
		return
	}
	if len(r.queue) >= most || r.bytes > queueBytes {
		r.leave(errBehind)
		return
	}
	r.queue = append(r.queue, it)
	r.bytes += len(it.Data)
	r.signal.Poke()
}

func (r *reader) pushText(s *step) {
	if r.left == nil {
		r.dirty[s] = struct{}{}
		r.signal.Poke()
	}
}

// leave ends the reader's time in the live feed. What waits for a reader that
// is behind is dropped: it reads it again from the database.
func (r *reader) leave(why error) {
	if r.left == nil {
		r.dropped = len(r.dirty)
		r.left, r.queue, r.dirty = why, nil, nil
		r.signal.Poke()
	}
}

// Follow sends a reader what its selector covers, from start on, until ctx
// ends or something fails.
func (f *Feed) Follow(ctx context.Context, sel model.Selector, start Start, sink Sink) error {
	tenant := start.Tenant
	for _, p := range sel.Parts() {
		if tenant == "" && len(p.Under) > 0 {
			tenant = p.Under.Tenant()
		}
	}
	found, need, err := f.checkThreads(ctx, tenant, sel)
	if err != nil {
		return err
	}
	if tenant == "" {
		tenant = found
	}
	at, known, err := f.begin(ctx, tenant, start)
	if err != nil {
		return err
	}
	sink = &discreet{Sink: sink, own: at.At}
	f.count.all.Add(1)
	defer f.count.all.Add(-1)
	if known {
		err = sink.Checkpoint(at, false)
	} else {
		err = sink.Reload(at)
	}
	if err != nil {
		return err
	}
	for {
		r, err := f.catchUp(ctx, tenant, sel, need, &at, sink)
		if err == nil {
			err = f.live(ctx, r, &at, sink)
		}
		switch {
		case errors.Is(err, errBehind):
			f.fellBehind(ctx, r)
		case errors.Is(err, errReload):
			p, err := f.head(ctx, tenant)
			if err != nil {
				return err
			}
			at = model.Cursor{Generation: p.Generation, At: p.End}
			if err := sink.Reload(at); err != nil {
				return err
			}
		default:
			return err
		}
	}
}

// discreet keeps the ids of other threads out of a reader's cursors. A place in
// the feed can be that of an event which the reader doesn't get, and on Postgres
// that names the event's thread. A checkpoint then goes back to the beginning of
// that transaction, but not behind what the reader has.
type discreet struct {
	Sink
	own model.Position // of the last event sent, or where the reader began
}

func (d *discreet) Event(e model.Event, c model.Cursor) error {
	d.own = c.At
	return d.Sink.Event(e, c)
}

func (d *discreet) Checkpoint(c model.Cursor, live bool) error {
	if c.At.Thread != "" && c.At != d.own {
		c.At = model.Position{N: c.At.N}
		if c.At.Before(d.own) {
			c.At = d.own
		}
	}
	return d.Sink.Checkpoint(c, live)
}

// checkThreads makes sure that the threads a selector names are there, and
// that its trees are named by their roots. It doesn't say which root a thread
// has, because that one can be outside of the caller's grant. It returns the
// tenant of the first one, and what the instance has to hear from the others for
// the selector's early text: the tenant of each scope, and the root of the tree of
// each thread. A scope can cover threads that come later, and a thread's root never
// changes.
func (f *Feed) checkThreads(ctx context.Context, tenant string, sel model.Selector) (string, bus.Need, error) {
	var need bus.Need
	for _, p := range sel.Parts() {
		if len(p.Under) > 0 && !slices.Contains(need.Tenants, p.Under.Tenant()) {
			need.Tenants = append(need.Tenants, p.Under.Tenant())
		}
	}
	ids := sel.Threads()
	if len(ids) == 0 {
		return "", need, nil
	}
	var threads []model.Thread
	if err := f.read(ctx, tenant, func(ctx context.Context) (err error) { threads, err = f.st.Threads(ctx, ids); return err }); err != nil {
		return "", need, err
	}
	roots := map[string]bus.Root{}
	for _, th := range threads {
		roots[th.ID] = bus.Root{ID: th.RootID, Tenant: th.Scope.Tenant()}
	}
	for _, p := range sel.Parts() {
		id := p.Thread + p.Tree
		if id == "" {
			continue
		}
		root, ok := roots[id]
		if !ok {
			return "", need, model.NoThread(id)
		}
		if p.Tree != "" && root.ID != p.Tree {
			return "", need, &model.FixError{Err: fmt.Errorf("%w: thread %s is not the root of a tree", model.ErrInvalid, id),
				Fix: "follow the tree of its root, or the thread alone"}
		}
		if !slices.Contains(need.Roots, root) {
			need.Roots = append(need.Roots, root)
		}
	}
	return threads[0].Scope.Tenant(), need, nil
}

// read runs a read of the database for one reader when it is its turn. One that
// hangs would keep the turn from others, so it has a deadline.
func (f *Feed) read(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if err := f.turns.take(ctx, tenant); err != nil {
		return err
	}
	defer f.turns.give(tenant)
	ctx, cancel := store.Within(ctx)
	defer cancel()
	f.o.Metrics.FeedRead(ctx, telemetry.ReadSingle)
	return fn(ctx)
}

func (f *Feed) head(ctx context.Context, tenant string) (p store.Page, err error) {
	err = f.read(ctx, tenant, func(ctx context.Context) error {
		p, err = f.noted(ctx, func() (store.Page, error) { return f.st.Tail(ctx, model.Position{}, 0) })
		return err
	})
	return p, err
}

// begin finds the reader's first cursor, and says whether the one it came with
// still counts.
func (f *Feed) begin(ctx context.Context, tenant string, start Start) (at model.Cursor, known bool, err error) {
	if c := start.Cursor; c != nil {
		f.mu.Lock()
		ok := f.active && f.fresh() && f.generation == c.Generation && !f.to.Before(c.At)
		f.mu.Unlock()
		if ok {
			return *c, true, nil
		}
	}
	p, err := f.head(ctx, tenant)
	if err != nil {
		return model.Cursor{}, false, err
	}
	at = model.Cursor{Generation: p.Generation, At: p.End}
	if c := start.Cursor; c != nil {
		// A place that the log hasn't reached is from a store that lost
		// commits, even if nobody raised the generation.
		if c.Generation != p.Generation || p.End.Before(c.At) {
			return at, false, nil
		}
		return *c, true, nil
	}
	if start.Beginning {
		at.At = model.Position{}
	}
	return at, true, nil
}

// catchUp sends what the database has after at, until the reader can join the
// live feed.
func (f *Feed) catchUp(ctx context.Context, tenant string, sel model.Selector, need bus.Need, at *model.Cursor, sink Sink) (*reader, error) {
	caughtUp := false
	last := time.Now()
	for {
		if r, err := f.join(sel, need, *at, caughtUp); r != nil || err != nil {
			return r, err
		}
		var p store.Page
		_, span := f.o.Tracer.Background(ctx, telemetry.SpanFeedCatchUp, telemetry.Attrs{Tenant: tenant})
		if err := f.read(ctx, tenant, func(ctx context.Context) (err error) {
			err = pace.ErrCaught // what it is if the store panics
			defer func() { read(span, p, err) }()
			p, err = f.noted(ctx, func() (store.Page, error) { return f.st.Feed(ctx, sel, at.At, f.o.Page) })
			return err
		}); err != nil {
			return nil, err
		}
		if p.Generation != at.Generation {
			return nil, errReload
		}
		for _, e := range p.Events {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			at.At = e.At
			if err := sink.Event(e.Event, *at); err != nil {
				return nil, err
			}
			last = time.Now()
		}
		if at.At.Before(p.To) {
			at.At = p.To
		}
		if time.Since(last) > f.o.Checkpoint/2 {
			// A long way through the events of others.
			if err := sink.Checkpoint(*at, false); err != nil {
				return nil, err
			}
			last = time.Now()
		}
		caughtUp = !p.More
	}
}

// join makes a reader live if the events after its place are at hand. If
// nobody is live, one that has caught up says where the feed starts. Events that
// no read has confirmed lately are not at hand: the reader asks the store, which
// says what is still there or fails.
func (f *Feed) join(sel model.Selector, need bus.Need, at model.Cursor, caughtUp bool) (*reader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.active {
		if !caughtUp {
			return nil, nil
		}
		f.active, f.generation, f.from, f.to, f.recent = true, at.Generation, at.At, at.At, nil
		f.deletes, f.confirmed = -1, time.Time{} // not known yet
		f.floor = at.At
		f.started.Poke()
	}
	if f.generation != at.Generation {
		if f.generation > at.Generation {
			return nil, errReload
		}
		// The feed is about to find out. This reader waits for that.
		f.news.Poke()
	}
	fresh := f.fresh()
	if at.At.Before(f.from) || !fresh && !caughtUp {
		return nil, nil
	}
	r := &reader{joined: time.Now(), sel: sel, need: need, signal: pace.NewNudge(), after: at.At, waits: true, dirty: map[*step]struct{}{}, has: map[stepKey]stored{}}
	for _, it := range f.recent {
		if at.At.Before(it.At) && r.covers(it.ThreadID, it.Root, it.Scope) {
			r.queue = append(r.queue, it)
			r.bytes += len(it.Data)
		}
	}
	if len(r.queue) > 0 && !fresh {
		return nil, nil
	}
	if !caughtUp && (len(r.queue) > f.o.Queue/2 || r.bytes > queueBytes/2) {
		return nil, nil // it would soon be behind again
	}
	f.readers.add(r)
	if r.textless = !fresh; fresh {
		f.offerTexts(r)
	}
	r.signal.Poke()
	return r, nil
}

// offerTexts gives a reader the early text at hand. f is locked.
func (f *Feed) offerTexts(r *reader) {
	if r.left != nil {
		return
	}
	for _, s := range f.texts {
		if len(s.buf) > 0 && r.covers(s.thread, s.root, s.scope) {
			r.dirty[s] = struct{}{}
			r.signal.Poke()
		}
	}
}

func (r *reader) covers(thread, root string, scope model.Scope) bool {
	for _, p := range r.sel.Parts() {
		if p.Thread == thread && thread != "" || p.Tree == root && root != "" || p.Under.Contains(scope) {
			return true
		}
	}
	return false
}

// live sends a reader what the feed gives it until it leaves.
func (f *Feed) live(ctx context.Context, r *reader, at *model.Cursor, sink Sink) error {
	f.count.live.Add(1)
	defer f.count.live.Add(-1)
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.readers.remove(r)
		f.emptySince = time.Now()
	}()
	// The reader is in the log already. It hears that it has everything once the
	// instance also listens for its early text, so that none of it is missed after
	// that for want of asking.
	defer f.listen(r)()
	listens := r.listens
	// What was stored while nobody here followed its tenant may not be read yet.
	// Then the reader waits for one read that begins from now on, and no longer:
	// with many writers there is always something that is not read.
	f.locked(func() {
		if f.behind() {
			r.unread = time.Now()
			f.news.Poke()
		}
	})
	quiet := time.NewTimer(f.o.Checkpoint)
	defer quiet.Stop()
	soon := time.NewTimer(0) // for early text that waits for its round
	defer soon.Stop()
	var textAt time.Time
	tick := false // a checkpoint is due, whatever it says
	for {
		f.mu.Lock()
		left := r.left
		events := r.queue
		r.queue, r.bytes = nil, 0
		to := f.to
		live := r.waits && listens == nil && r.unread.IsZero() && f.current(&r.goal)
		if live {
			r.waits, r.goal = false, nil
		}
		f.mu.Unlock()
		for _, it := range events {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			at.At = it.At
			if err := sink.Event(it.Event, *at); err != nil {
				return err
			}
			f.delivered(ctx, r, it)
		}
		if left != nil {
			return left
		}
		if at.At.Before(to) {
			at.At = to
		}
		if live || tick {
			tick = false
			if err := sink.Checkpoint(*at, live); err != nil {
				return err
			}
		}
		texts, wait := f.takeTexts(r, events, textAt)
		if len(texts) > 0 {
			textAt = time.Now()
		}
		for _, t := range texts {
			if err := sink.Text(t); err != nil {
				return err
			}
		}
		if wait > 0 {
			soon.Reset(wait)
		}
		if len(events) > 0 || len(texts) > 0 {
			quiet.Reset(f.o.Checkpoint)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-listens:
			listens = nil
		case <-r.signal.C():
		case <-soon.C:
		case <-quiet.C:
			tick = true
			f.mu.Lock()
			r.waits, r.goal = true, nil
			f.mu.Unlock()
			quiet.Reset(f.o.Checkpoint)
		}
	}
}

// takeTexts returns the early text that the reader doesn't have, after sent,
// the events that it got just now. If it got some a moment ago, it says how
// long to wait instead.
func (f *Feed) takeTexts(r *reader, sent []*item, last time.Time) ([]model.EarlyText, time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, it := range sent {
		if it.Type == model.EventTurnEnded {
			for k := range r.has {
				if k.thread == it.ThreadID && k.turn == it.TurnID {
					delete(r.has, k)
				}
			}
		}
		if it.text == nil {
			continue
		}
		k := stepKey{it.ThreadID, it.TurnID, it.StepKey}
		if h, ok := r.has[k]; !ok || h.attempt < it.text.attempt || h.attempt == it.text.attempt && h.end < it.text.end {
			r.has[k] = *it.text
		}
		// Text that waited for this one can follow now.
		if s := f.texts[k]; s != nil && len(s.buf) > 0 && r.left == nil {
			r.dirty[s] = struct{}{}
		}
	}
	if len(r.dirty) == 0 {
		return nil, 0
	}
	// A reader that is ahead of the feed may have the end of a turn already that
	// the feed still keeps text of. It gets early text once the feed is where it
	// is: by then the feed has let go of what is over.
	if f.to.Before(r.after) {
		return nil, textGap
	}
	if wait := textGap - time.Since(last); wait > 0 {
		return nil, wait
	}
	var out []model.EarlyText
	for s := range r.dirty {
		delete(r.dirty, s)
		if f.texts[s.stepKey] != s || len(s.buf) == 0 {
			continue
		}
		h, ok := r.has[s.stepKey]
		if !ok || h.attempt < s.attempt {
			// Its first text of this attempt. What is before is in the log, and
			// this reader has that or doesn't want it.
			h = stored{attempt: s.attempt, end: s.start}
		}
		if h.attempt > s.attempt || h.end < s.start || h.end >= s.end() {
			continue // void, or the log comes first, or nothing new
		}
		out = append(out, model.EarlyText{Thread: s.thread, Turn: s.turn, Step: s.step, Attempt: s.attempt,
			Offset: h.end, Text: string(s.buf[h.end-s.start:])})
		h.end = s.end()
		r.has[s.stepKey] = h
	}
	return out, 0
}
