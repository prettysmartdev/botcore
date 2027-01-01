package engine_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// looks is a store that counts the looks that the bus can cause, and whose
// notifications can fail.
type looks struct {
	store.Store
	tail, ready, deletions, cancelled atomic.Int64
	mute                              atomic.Int64 // how many times sending still fails
	movesNone                         atomic.Bool  // MoveInbox finds every thread locked
	decisions                         atomic.Int64
}

func (l *looks) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	l.decisions.Add(1)
	return l.Store.Decisions(ctx, ids)
}

func (l *looks) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	if l.movesNone.Load() {
		return nil, store.ErrLocked
	}
	return l.Store.MoveInbox(ctx, thread, limit)
}

func (l *looks) Tail(ctx context.Context, after model.Position, limit int) (store.Page, error) {
	l.tail.Add(1)
	return l.Store.Tail(ctx, after, limit)
}

func (l *looks) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	l.ready.Add(1)
	return l.Store.Ready(ctx, rts, runners, limit, perTenant)
}

func (l *looks) TakeDeletions(ctx context.Context, rts []store.RuntimeVersion, redelivery time.Duration, limit int) ([]model.Deletion, error) {
	l.deletions.Add(1)
	return l.Store.TakeDeletions(ctx, rts, redelivery, limit)
}

func (l *looks) CancelledOf(ctx context.Context, owners []string) ([]store.RunningTurn, error) {
	l.cancelled.Add(1)
	return l.Store.CancelledOf(ctx, owners)
}

func (l *looks) Notifier() store.Notifier { return &failing{l.Store.Notifier(), l} }

type failing struct {
	store.Notifier
	l *looks
}

func (f *failing) Sender(ctx context.Context) (store.Sender, error) {
	s, err := f.Notifier.Sender(ctx)
	return &failingSender{s, f.l}, err
}

type failingSender struct {
	store.Sender
	l *looks
}

func (s *failingSender) Send(ctx context.Context, payload string) error {
	if s.l.mute.Add(-1) >= 0 {
		return errors.New("the connection broke")
	}
	return s.Sender.Send(ctx, payload)
}

// two is a pair of engines on one Postgres that find nothing by themselves: every
// sweep, poll and lease is an hour away. So what one learns of the other came over
// the bus.
func two(t *testing.T) (a, b *rig, onB *looks) { return twoOn(t, "") }

// twoOn is two with the bus of that name between them. Without a name it is the
// one that botcore chooses.
func twoOn(t *testing.T, name string) (a, b *rig, onB *looks) {
	t.Helper()
	t.Parallel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	on := func(db *dbtest.DB) (*rig, *looks) {
		st := &looks{Store: db.Store}
		e, err := engine.New(st, engine.Filled(engine.Options{LeaseTTL: time.Hour, SweepInterval: time.Hour, PollInterval: time.Hour, Workers: 4,
			Bus: name, MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		done, ended := make(chan error, 1), make(chan struct{})
		go func() { done <- e.Run(ctx); close(ended) }()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Run: %v", err)
			}
			e.Close()
		})
		return &rig{T: t, ctx: ctx, db: db, st: st, e: e, stop: cancel, ended: ended}, st
	}
	a, _ = on(db)
	b, onB = on(db.Another(t))
	await.Until(a, "both to listen", func() bool {
		if name == "" {
			return a.e.BusStatus().Connected == 2 && b.e.BusStatus().Connected == 2
		}
		var n int
		db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name = 'botcore_' || md5(current_schema()) || '/listen' AND query ILIKE 'LISTEN%'`)
		return n == 2
	})
	return a, b, onB
}

// muted makes the next sends of an engine fail.
func (r *rig) muted(n int64) { r.st.(*looks).mute.Store(n) }

func (rn *runner) cancelOf(turnID string) {
	rn.Helper()
	if w := rn.next(); w.Cancel == nil || w.Cancel.Turn != turnID {
		rn.Fatalf("runner %s was sent %+v; want the cancel of turn %s", rn.id, w, turnID)
	}
	if rn.cancelled == nil {
		rn.cancelled = map[string]bool{}
	}
	rn.cancelled[turnID] = true
}

func TestCancelReachesARunnerElsewhere(t *testing.T) {
	a, b, _ := two(t)
	rn := b.connect("r1", "agent", "v1", 5)
	for _, broken := range []int64{0, 3} {
		thread, id := a.submit("agent")
		rn.assignment()
		a.muted(broken) // what can't be sent is sent later
		a.ok(a.e.Cancel(a.ctx, model.CancelTarget{Thread: thread}))
		rn.cancelOf(id)
	}
}

// The stream that a runner had here is dead, and nobody knows yet. It lives on at
// the other instance.
func TestCancelPassesADeadStream(t *testing.T) {
	a, b, _ := two(t)
	a.connect("r1", "nothing", "v1", 1)
	rn := b.connect("r1", "agent", "v1", 1)
	thread, id := a.submit("agent")
	rn.assignment()
	a.ok(a.e.Cancel(a.ctx, model.CancelTarget{Thread: thread}))
	rn.cancelOf(id)
}

// A stream that can't take a cancel is not a stream any more.
func TestCancelDropsABrokenStream(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 1)
	thread, _ := r.submit("agent")
	rn.assignment()
	rn.broken.Store(true)
	r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Thread: thread}))
	if rn.dropped.Load() != 1 || r.e.Runners.ByID("r1") != nil {
		t.Errorf("the stream was dropped %d times", rn.dropped.Load())
	}
}

// The end of a turn cancels those that its children run, wherever that is.
func TestCancelOfAChildReachesItsRunner(t *testing.T) {
	a, b, _ := two(t)
	parent := a.connect("p", "agent", "v1", 1)
	here, there := a.connect("c1", "here", "v1", 1), b.connect("c2", "there", "v1", 1)
	a.submit("agent")
	p := parent.assignment()
	a.ok(a.st.Fenced(a.ctx, p.Lease, func(f store.Fenced) error {
		for _, runtime := range []string{"here", "there"} {
			if _, err := f.Spawn(a.ctx, store.NewChild{Turn: p.Turn.ID, Key: runtime, Runtime: runtime}); err != nil {
				return err
			}
		}
		return nil
	}))
	a.e.Nudge(a.ctx)
	b.e.Nudge(b.ctx)
	first, second := here.assignment(), there.assignment()
	_, err := a.e.Turns.End(a.ctx, p.Lease, p.Turn.ID, model.TurnFailed, nil, "it went wrong", nil)
	a.ok(err)
	here.cancelOf(first.Turn.ID)
	there.cancelOf(second.Turn.ID)
}

// A runner has one slot, and hands a thread back through an instance that it
// isn't connected to.
func TestFreedSlotIsKnownElsewhere(t *testing.T) {
	a, b, onB := two(t)
	rn := b.connect("r1", "agent", "v1", 1)
	a.submit("agent")
	first := rn.assignment()
	next, err := a.e.Turns.End(a.ctx, first.Lease, first.Turn.ID, model.TurnDone, nil, "", nil)
	a.ok(err)
	if next != nil {
		t.Fatalf("another turn: %+v", next)
	}
	seen := onB.ready.Load()
	_, waits := a.submit("agent")
	await.Until(a, "the other engine to look at what waits", func() bool { return onB.ready.Load() > seen })
	rn.idle()
	_, err = a.e.Turns.SaveRefs(a.ctx, first.Lease, nil, true, "")
	a.ok(err)
	a.e.SlotFreed(a.ctx, first.Lease.Owner)
	if got := rn.assignment(); got.Turn.ID != waits {
		t.Fatalf("got turn %s; want %s", got.Turn.ID, waits)
	}
}

// sink takes what a live reader gets.
type sink struct {
	mu   sync.Mutex
	got  []model.Event
	text []model.EarlyText
	live bool
}

func (s *sink) Event(e model.Event, _ model.Cursor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, e)
	return nil
}

func (s *sink) Text(t model.EarlyText) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.text = append(s.text, t)
	return nil
}

func (s *sink) Checkpoint(_ model.Cursor, live bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = s.live || live
	return nil
}

func (s *sink) Reload(model.Cursor) error { return errors.New("the generation was raised") }

func (s *sink) types() (out []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.got {
		out = append(out, e.Type)
	}
	return out
}

// follow is a reader who is live. The channel has how it ended.
func (r *rig) follow(sel model.Selector) (*sink, <-chan error) {
	r.Helper()
	s, done := &sink{}, make(chan error, 1)
	ctx, cancel := context.WithCancel(r.ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); done <- r.e.Feed.Follow(ctx, sel, feed.Start{}, s) }()
	r.Cleanup(func() { cancel(); <-ended })
	await.Until(r, "the reader to be live", func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.live })
	return s, done
}

func TestDeleteEndsAReaderElsewhere(t *testing.T) {
	a, b, _ := two(t)
	thread, _ := a.submit("nobody has this one")
	_, done := b.follow(model.Selector{Thread: thread})
	a.ok(a.e.Delete(a.ctx, thread, false))
	if err := await.Get(t, "the subscription to end", done); !errors.Is(err, model.ErrNotFound) {
		t.Errorf("it ended with %v; want ErrNotFound", err)
	}
}

// An instance stops, and a last call deletes a thread after its Run has ended.
// The bus still carries that to the other instance, which looks at the database
// once an hour here.
func TestLastCallIsHeardElsewhere(t *testing.T) {
	for _, name := range []string{"", "postgres"} {
		t.Run(cmp.Or(name, "nats"), func(t *testing.T) {
			a, b, _ := twoOn(t, name)
			thread, _ := a.submit("nobody has this one")
			_, done := b.follow(model.Selector{Thread: thread})
			a.stop()
			await.Get(t, "the instance to stop", a.ended)
			// The call takes its time. An instance that finds another one gone looks at
			// the database once, and that is over by then.
			time.Sleep(1500 * time.Millisecond)
			a.ok(a.e.Delete(context.Background(), thread, false))
			a.e.Flush(context.Background())
			// At once, and not when the other instance looks because this one has been
			// gone for a while.
			select {
			case err := <-done:
				if !errors.Is(err, model.ErrNotFound) {
					t.Errorf("it ended with %v; want ErrNotFound", err)
				}
			case <-time.After(3 * time.Second):
				t.Error("the other instance did not hear of the last call")
			}
		})
	}
}

// listen hears what goes over the bus until the test ends. The function that it
// returns says whether a message with the kind has come. All of them hold nothing
// but a sender and kinds.
func (r *rig) listen() (said func(letter string) func() bool) {
	r.Helper()
	var mu sync.Mutex
	var payloads []string
	listening, done := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(r.ctx)
	go func() {
		defer close(done)
		_ = r.db.Store.Notifier().Listen(ctx, func() { close(listening) }, func(p string) {
			mu.Lock()
			defer mu.Unlock()
			payloads = append(payloads, p)
		})
	}()
	r.Cleanup(func() {
		cancel()
		<-done
		for _, p := range payloads {
			if !regexp.MustCompile(`^[A-Z2-7]{12}:[swdcfi]{1,6}$`).MatchString(p) {
				r.Errorf("the payload %q", p)
			}
		}
	})
	<-listening
	return func(letter string) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			return slices.ContainsFunc(payloads, func(p string) bool { return regexp.MustCompile(`:[a-z]*` + letter).MatchString(p) })
		}
	}
}

// A submit waits at one instance, and another one decides it.
func TestSubmitDecidedElsewhere(t *testing.T) {
	a, b, _ := twoOn(t, "postgres")
	said := a.listen()
	a.st.(*looks).movesNone.Store(true)
	thread := a.thread("agent")
	type answer struct {
		store.Submitted
		err error
	}
	got := make(chan answer, 1)
	a.ok(a.db.InTx(a.ctx, func(tx driver.Tx) error {
		if err := dbtest.ExecTx(a.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, thread); err != nil {
			return err
		}
		go func() {
			d, err := a.e.Submit(a.ctx, thread, store.Submission{Key: "k"})
			got <- answer{d, err}
		}()
		await.Until(a, "the submit to wait", func() bool { return a.st.(*looks).decisions.Load() > 0 })
		return nil
	}))
	d := await.Get(t, "the submit to be decided", got)
	if d.err != nil || !d.Created || d.Turn.Status != model.TurnQueued {
		t.Fatalf("got %+v, %v; want a new turn", d.Submitted, d.err)
	}
	rn := b.connect("r1", "agent", "v1", 1)
	if of := rn.assignment(); of.Turn.ID != d.Turn.ID {
		t.Errorf("turn %s runs; want %s", of.Turn.ID, d.Turn.ID)
	}
	await.Until(a, "the notice that submits were decided", said("i"))
}

// Text that a runner of one instance sends early is for the readers there. Those
// of the other get it from the log. And no notification says more than that
// something of a kind happened.
func TestNoticesHoldNoIDs(t *testing.T) {
	a, b, _ := twoOn(t, "postgres")
	said := a.listen()

	acme := model.Selector{Under: model.Scope{"acme"}}
	here, _ := b.follow(acme)
	there, _ := a.follow(acme)
	rn := b.connect("a runner with a name", "agent", "v1", 1)
	thread, id := a.submit("agent")
	l := rn.assignment().Lease
	_, err := b.e.Turns.Begin(b.ctx, l, id, "k", model.StepSpec{Effect: model.EffectPure}, nil)
	b.ok(err)
	b.ok(b.e.EarlyText(b.ctx, l, id, "k", 0, "secret"))
	await.Until(b, "the text at the same instance", func() bool { here.mu.Lock(); defer here.mu.Unlock(); return len(here.text) == 1 })
	_, err = b.e.Turns.Text(b.ctx, l, id, "k", 0, "secret words")
	b.ok(err)
	stored := func(s *sink) func() bool {
		return func() bool { got := s.types(); return len(got) > 0 && got[len(got)-1] == model.EventStepText }
	}
	await.Until(a, "the stored text at the other instance", stored(there))
	await.Until(b, "the stored text at the same instance", stored(here))
	there.mu.Lock()
	if len(there.text) > 0 {
		t.Errorf("the reader at the other instance got %+v", there.text)
	}
	var text struct{ Text string }
	if err := json.Unmarshal(there.got[len(there.got)-1].Data, &text); err != nil || text.Text != "secret words" {
		t.Errorf("the stored text is %q, %v", text.Text, err)
	}
	there.mu.Unlock()
	a.ok(a.e.Cancel(a.ctx, model.CancelTarget{Turn: id}))
	rn.cancelOf(id)
	a.e.SlotFreed(a.ctx, l.Owner)
	a.ok(a.e.Delete(a.ctx, thread, true))
	for _, letter := range []string{"s", "w", "d", "c", "f"} {
		await.Until(a, "a notice of the kind "+letter, said(letter))
	}
}

// A role that may only connect to the database can send whatever it likes. No
// reader and no runner sees anything of it, and an instance looks at the database
// no more often than the limit.
func TestForgedNotices(t *testing.T) {
	a, b, onB := twoOn(t, "postgres")
	reader, _ := b.follow(model.Selector{Under: model.Scope{"acme"}})
	rn := b.connect("r1", "agent", "v1", 1)
	thread, id := a.submit("agent")
	rn.assignment()
	await.Until(b, "the reader to see the turn start", func() bool { return len(reader.types()) == 1 })
	send := func(payloads string, args ...any) {
		t.Helper()
		if _, err := a.db.Pool().Exec(a.ctx, `SELECT count(pg_notify('botcore_' || md5(current_schema()), p)) FROM (`+payloads+`) f (p)`, args...); err != nil {
			t.Fatal(err)
		}
	}

	// In the form of botcore's own, of now and of before, for a turn that runs.
	old, err := json.Marshal(map[string]any{"f": "x", "s": true, "w": true, "d": true,
		"c": []any{map[string]any{"r": "r1", "h": thread, "t": id}},
		"x": []any{map[string]any{"h": thread, "r": thread, "s": []string{"acme"}, "t": id, "k": "k", "a": 1, "o": 0, "x": "forged"}}})
	a.ok(err)
	send(`VALUES ($1), ($2), ($3), ('')`, string(old), "AAAAAAAAAAAA:"+thread, "cancel "+id)
	counts := []*atomic.Int64{&onB.tail, &onB.ready, &onB.deletions, &onB.cancelled}
	before := make([]int64, len(counts))
	for i, c := range counts {
		before[i] = c.Load()
	}
	began := time.Now()
	const letters = `translate(lpad(to_hex(n), 12, 'A'), '0189abcdef', 'GHIJKLMNOP')`
	for time.Since(began) < 3*time.Second {
		send(`SELECT ` + letters + ` || ':swdcfi' FROM generate_series(1, 2000) n`)
	}
	await.Until(b, "the looks", func() bool { return onB.cancelled.Load() > before[3] })
	// Each kind causes a look every 25 ms at most, after the first few. Two kinds
	// each make an engine read the log and look for ready threads.
	for i, by := range []int64{2, 2, 1, 1} {
		n := counts[i].Load() - before[i]
		if most := by * (int64(time.Since(began)/(25*time.Millisecond)) + 10); n > most || n == 0 {
			t.Errorf("look %d: %d times in %v; want at most %d", i, n, time.Since(began), most)
		}
	}
	rn.idle()
	reader.mu.Lock()
	if len(reader.got) != 1 || len(reader.text) != 0 {
		t.Errorf("the reader got %+v and %+v", reader.got, reader.text)
	}
	reader.mu.Unlock()

	// What is true gets through as before, and once however often it is told.
	a.ok(a.e.Cancel(a.ctx, model.CancelTarget{Turn: id}))
	rn.cancelOf(id)
	for range 5 {
		seen := onB.cancelled.Load()
		send(`VALUES ('AAAAAAAAAAAA:c')`)
		await.Until(b, "another look", func() bool { return onB.cancelled.Load() > seen })
	}
	rn.idle()
	// A stream that is new hasn't heard it.
	again := &runner{rig: b, id: rn.id, work: make(chan model.Work, 100)}
	b.attach(again, "agent", "v1", 1)
	send(`VALUES ('AAAAAAAAAAAA:c')`)
	again.cancelOf(id)
}

// A runner that lost its thread a moment after its text was let through gets
// nothing more to the readers, from the commit of the loss on.
func TestTextOfAStaleRunnerIsNotPassedOn(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = 5 * time.Second }) // the longest wait for a take-over
	reader, _ := r.follow(model.Selector{Under: model.Scope{"acme"}})
	rn := r.connect("r1", "agent", "v1", 1)
	thread, id := r.submit("agent")
	l := rn.assignment().Lease
	begin := func(l model.Lease) {
		t.Helper()
		_, err := r.e.Turns.Begin(r.ctx, l, id, "k", model.StepSpec{Effect: model.EffectPure}, nil)
		r.ok(err)
	}
	begin(l)
	r.ok(r.e.EarlyText(r.ctx, l, id, "k", 0, "one"))
	rn.remove()
	other := r.connect("r2", "agent", "v1", 1)
	r.db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, thread, r.db.Time(time.Now().Add(-time.Hour)))
	taken := other.assignment().Lease
	if err := r.e.EarlyText(r.ctx, l, id, "k", 3, " stale"); !errors.Is(err, model.ErrLeaseLost) {
		t.Fatalf("text of the old owner: %v; want ErrLeaseLost", err)
	}
	begin(taken)
	r.ok(r.e.EarlyText(r.ctx, taken, id, "k", 0, "two"))
	await.Until(r, "the new owner's text", func() bool {
		reader.mu.Lock()
		defer reader.mu.Unlock()
		return len(reader.text) > 0 && reader.text[len(reader.text)-1].Text == "two"
	})
	reader.mu.Lock()
	defer reader.mu.Unlock()
	for _, p := range reader.text {
		if p.Text != "one" && p.Text != "two" || (p.Text == "two") != (p.Attempt == 2) {
			t.Errorf("the reader got %+v", p)
		}
	}
}
