package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// given keeps the function that the engine gives the store.
type given struct {
	telling
	announce func(context.Context, store.Committed)
}

func (g *given) SetAnnouncer(fn func(context.Context, store.Committed)) { g.announce = fn }

// named is a driver with a name of its choice.
type named struct {
	*queuetest.Throwaway
	name string
}

func (n named) Info() driver.QueueInfo { return driver.QueueInfo{Name: n.name} }

// Wakes go to the other instances over the bus only if no driver carries them.
// What a driver calls itself says nothing about that.
func TestWhoTellsOtherInstances(t *testing.T) {
	throwaway := queuetest.NewThrowaway(t, queuetest.Modes[0])
	for name, tc := range map[string]struct {
		queue driver.Queue
		want  bool
	}{
		"the built-in queue":         {nil, true},
		"a driver":                   {throwaway, false},
		"a driver named \"builtin\"": {named{throwaway, "builtin"}, false},
	} {
		st := &given{telling: telling{Store: dbtest.Open(t).Store}}
		e, err := New(st, Filled(Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1, Queue: tc.queue, Bus: "postgres"}))
		if err != nil {
			t.Fatal(err)
		}
		st.announce(t.Context(), store.Committed{Wakes: []driver.Wake{{Thread: "t", Tenant: "acme"}}})
		if tells := st.told(t, e) == "work"; tells != tc.want {
			t.Errorf("%s: the engine tells others of wakes: %v; want %v", name, tells, tc.want)
		}
	}
}

// contexts is a driver that keeps the context of the last wake.
type contexts struct {
	*queuetest.Throwaway
	left time.Duration
	err  error
}

func (q *contexts) Wake(ctx context.Context, _ driver.Wake) error {
	until, _ := ctx.Deadline()
	q.left, q.err = time.Until(until), ctx.Err()
	return nil
}

// A call can be cut off right after its commit. What it did is announced all the
// same, but not for as long as a driver may hang.
func TestAnnouncingOutlivesTheCall(t *testing.T) {
	st, q := &given{telling: telling{Store: dbtest.Open(t).Store}}, &contexts{Throwaway: queuetest.NewThrowaway(t, queuetest.Modes[0])}
	if _, err := New(st, Filled(Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1, Queue: q, Bus: "postgres"})); err != nil {
		t.Fatal(err)
	}
	over, cancel := context.WithCancel(t.Context())
	cancel()
	st.announce(over, store.Committed{Wakes: []driver.Wake{{Thread: "t", Tenant: "acme"}}})
	if q.err != nil || q.left <= 0 || q.left > time.Minute {
		t.Errorf("the wake of a call that is over got a context with the error %v and %v left", q.err, q.left)
	}
}

// waited is a store whose submits wait until another instance decides them.
type waited struct {
	store.Store
	decided atomic.Bool
}

func (*waited) SetLease(time.Duration)                              {}
func (*waited) SetAnnouncer(func(context.Context, store.Committed)) {}
func (*waited) Notifier() store.Notifier                            { return nil }
func (*waited) CatchUps(n int) int                                  { return n }

func (*waited) Submit(context.Context, string, store.Submission) (own store.Submitted, others []store.Submitted, _ error) {
	return store.Submitted{ID: "row", Turn: model.Turn{ID: "row", Status: model.TurnPending}}, nil, nil
}

func (*waited) MoveInbox(context.Context, string, int) ([]store.Submitted, error) {
	return nil, store.ErrLocked
}

func (*waited) Withdraw(context.Context, string) (bool, error) { return true, nil }

func (w *waited) Decisions(context.Context, []string) (map[string]store.Submitted, error) {
	if !w.decided.Load() {
		return nil, nil
	}
	return map[string]store.Submitted{"row": {Turn: model.Turn{ID: "turn", Status: model.TurnQueued}}}, nil
}

// What another instance says about submits makes this one look at once, and not
// with the next poll. What it says itself doesn't: it has told its calls already.
func TestHearsOfDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &waited{}
		e, err := New(st, Filled(Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1}))
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 1)
		go func() {
			d, err := e.Submit(t.Context(), "thread", store.Submission{})
			got <- fmt.Sprint(d.Turn.ID, err)
		}()
		time.Sleep(2*time.Second + 50*time.Millisecond) // it polls every 250 ms by now
		st.decided.Store(true)
		e.heard(bus.Decided, nil, true)
		time.Sleep(10 * time.Millisecond)
		select {
		case s := <-got:
			t.Fatalf("its own message made it poll: %s", s)
		default:
		}
		e.heard(bus.Decided, nil, false)
		time.Sleep(10 * time.Millisecond)
		select {
		case s := <-got:
			if s != "turn<nil>" {
				t.Errorf("got %s; want the turn", s)
			}
		default:
			t.Error("the message of another instance didn't make it poll")
		}
	})
}

// telling is a store that keeps what its instance would tell the others.
type telling struct {
	store.Store
	sent []string
}

func (s *telling) Notifier() store.Notifier { return s }

func (s *telling) Listen(ctx context.Context, _ func(), _ func(string)) error {
	<-ctx.Done()
	return ctx.Err()
}

func (s *telling) Sender(context.Context) (store.Sender, error) { return s, nil }

func (s *telling) Send(_ context.Context, message string) error {
	s.sent = append(s.sent, message)
	return nil
}

func (*telling) Close() {}

// told returns the kinds that were published since the last call. Nothing runs, so
// Flush sends them all, in one message.
func (s *telling) told(t *testing.T, e *Engine) string {
	t.Helper()
	e.Flush(t.Context())
	names := map[rune]string{'s': "stored", 'w': "work", 'd': "deleted", 'c': "cancelled", 'f': "freed", 'i': "decided"}
	var kinds []string
	for _, message := range s.sent {
		_, letters, _ := strings.Cut(message, ":")
		for _, c := range letters {
			kinds = append(kinds, names[c])
		}
	}
	s.sent = nil
	return strings.Join(kinds, " ")
}

// pending is a store that leaves a submit with the key "here" in the inbox, as if its
// thread were locked for a moment.
type pending struct {
	store.Store
	put func(thread string) (id string)
}

func (p pending) Submit(ctx context.Context, thread string, s store.Submission) (own store.Submitted, others []store.Submitted, _ error) {
	if s.Key != "here" {
		return p.Store.Submit(ctx, thread, s)
	}
	id := p.put(thread)
	return store.Submitted{ID: id, Turn: model.Turn{ID: id, ThreadID: thread, Status: model.TurnPending}}, nil, nil
}

// What each operation of the engine tells the other instances: all that changed for
// them, and nothing if nothing did.
func TestAnnouncements(t *testing.T) {
	db := dbtest.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	put := func(thread, id, origin string) {
		db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, input, mode, origin, created_at)
			VALUES ($1, $2, 'acme', 'acme/', '[]', 'queue', $3, $4)`, id, thread, origin, db.Time(time.Now()))
	}
	rows := 0
	st := &telling{Store: pending{db.Store, func(thread string) string {
		rows++
		id := fmt.Sprintf("00000000-0000-4000-8000-0000000001%02d", rows)
		put(thread, id, store.OriginAPI)
		return id
	}}}
	// Without Run, nothing looks at the threads, and the leases outlast the test.
	e, err := New(st, Filled(Options{Workers: 1, LeaseTTL: 10 * time.Minute, MaxAttempts: 3, Tree: model.DefaultTreeLimits, Bus: "postgres",
		Logger: slog.New(slog.DiscardHandler)}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	does := func(what, want string, do func() error) {
		t.Helper()
		if err := do(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := st.told(t, e); got != want {
			t.Errorf("%s told of %q; want %q", what, got, want)
		}
	}
	rt := model.RuntimeInfo{Version: "1", Caps: model.Capabilities{Replay: true, Steer: true, Park: true}}
	thread := func() string {
		t.Helper()
		th, err := st.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "agent"})
		if err != nil {
			t.Fatal(err)
		}
		return th.ID
	}
	submit := func(thread, key string, mode model.SubmitMode) func() error {
		return func() error {
			_, err := e.Submit(ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}, Key: key, Mode: mode})
			return err
		}
	}
	var l model.Lease
	var head string // the turn that was offered last
	offered := func(o *model.Offer) {
		if o != nil {
			l, head = o.Lease, o.Turn
		}
	}
	claim := func(thread string) func() error {
		return func() error {
			got, err := st.Claim(ctx, thread, "r", 10*time.Minute)
			if err != nil || got == nil {
				return fmt.Errorf("claim: %v, %w", got, err)
			}
			o, err := e.Turns.Offer(ctx, *got, &rt)
			offered(o)
			return err
		}
	}
	accept := func() error { _, _, err := e.Accept(ctx, l, head, rt); return err }
	begin := func(key string, spec model.StepSpec) func() error {
		return func() error { _, err := e.Turns.Begin(ctx, l, head, key, spec, nil); return err }
	}
	commit := func(key string, events ...model.NewEvent) func() error {
		return func() error {
			_, err := e.Turns.Commit(ctx, l, head, key, json.RawMessage(`1`), nil, events, map[string]string{"dir": "x"}, []model.OutboxJob{{Queue: "mail"}})
			return err
		}
	}
	end := func(status model.TurnStatus) func() error {
		return func() error {
			o, err := e.Turns.End(ctx, l, head, status, nil, "", nil)
			offered(o)
			return err
		}
	}
	remove := func(thread string, tree bool) func() error {
		return func() error { return e.Delete(ctx, thread, tree) }
	}
	cancelled := func(target model.CancelTarget) func() error { return func() error { return e.Cancel(ctx, target) } }
	row := func(thread, id, origin string) func() error {
		return func() error {
			put(thread, id, origin)
			_, err := e.in.Look(ctx)
			return err
		}
	}
	pure := model.StepSpec{Effect: model.EffectPure}

	a := thread()
	does("Submit", "work", submit(a, "k", model.SubmitQueue))
	does("a repeated Submit", "", submit(a, "k", model.SubmitQueue))
	does("Offer", "", claim(a))
	does("Accept", "stored", accept)
	does("a repeated Accept", "", accept)
	does("Submit of steer", "", submit(a, "s", model.SubmitSteer))
	does("Begin of a step", "", begin("step", pure))
	does("Commit without events", "", commit("step"))
	does("Begin of another", "", begin("events", pure))
	does("Commit with events", "stored", commit("events", model.NewEvent{Type: "a"}))
	does("a repeated Commit", "", commit("events", model.NewEvent{Type: "a"}))
	does("Begin of a steer step", "stored", begin("steer", model.StepSpec{Steer: &model.Steer{}}))
	does("Renew", "", func() error { _, err := e.Turns.Renew(ctx, []model.Lease{l}); return err })
	does("SaveRefs", "", func() error { _, err := e.Turns.SaveRefs(ctx, l, map[string]string{"dir": "y"}, false, ""); return err })
	does("EarlyText", "", func() error {
		if err := begin("text", pure)(); err != nil {
			return err
		}
		return e.EarlyText(ctx, l, head, "text", 0, "hi")
	})
	does("Text", "stored", func() error { _, err := e.Turns.Text(ctx, l, head, "text", 0, "hi"); return err })

	// A child that waits, one that runs, and a parent that ends.
	children := map[string]string{}
	spawn := func(key string) func() error {
		return func() error {
			out, err := e.Turns.Begin(ctx, l, head, key, model.StepSpec{Spawn: &model.Spawn{Runtime: "agent"}}, nil)
			if err != nil {
				return err
			}
			var child struct {
				ID string `json:"thread_id"`
			}
			err = json.Unmarshal(out.Done.Value, &child)
			children[key] = child.ID
			return err
		}
	}
	does("Begin of a spawn", "stored work", spawn("ends"))
	for _, key := range []string{"goes", "waits", "runs"} {
		does("Begin of a spawn", "stored work", spawn(key))
	}
	parent, parentTurn := l, head
	does("Offer to a child", "", claim(children["ends"]))
	does("Accept of a child", "stored", accept)
	does("End of a child", "stored work", end(model.TurnDone))
	does("Delete of a child", "work deleted", remove(children["goes"], false))
	does("Offer to a child", "", claim(children["runs"]))
	does("Accept of a child", "stored", accept)
	l, head = parent, parentTurn
	does("End that cancels a child that runs", "stored work cancelled", end(model.TurnFailed))
	does("a repeated End", "", end(model.TurnFailed))
	does("Next without a turn", "", func() error { _, err := e.Turns.Next(ctx, l, rt); return err })
	does("Delete of a tree", "deleted", remove(a, true))

	// A question.
	b := thread()
	does("Submit", "work", submit(b, "", model.SubmitQueue))
	does("Offer", "", claim(b))
	does("Accept", "stored", accept)
	ask := model.StepSpec{Ask: &model.Ask{Question: json.RawMessage(`"?"`)}}
	does("Begin of a question", "stored", begin("ask", ask))
	does("Cancel of a parked turn", "work", cancelled(model.CancelTarget{Turn: head}))

	// Cancels.
	c := thread()
	does("Submit", "work", submit(c, "", model.SubmitQueue))
	does("Cancel of a queued turn", "work", cancelled(model.CancelTarget{Thread: c}))
	does("Offer that ends what was cancelled", "stored", claim(c))
	c = thread()
	does("Submit", "work", submit(c, "", model.SubmitQueue))
	does("Offer", "", claim(c))
	does("Accept", "stored", accept)
	does("Cancel of a running turn", "work cancelled", cancelled(model.CancelTarget{Tree: c}))
	does("a repeated Cancel", "work cancelled", cancelled(model.CancelTarget{Tree: c}))

	// A thread that is given up.
	d := thread()
	does("Submit", "work", submit(d, "", model.SubmitQueue))
	does("Offer", "", claim(d))
	does("Withdraw", "work", func() error { return e.Turns.Withdraw(ctx, l) })
	does("Offer", "", claim(d))
	does("Accept", "stored", accept)
	does("SaveRefs that hands a turn back", "stored work", func() error {
		_, err := e.Turns.SaveRefs(ctx, l, nil, true, head)
		return err
	})
	does("SlotFreed of a runner that is connected elsewhere", "freed", func() error { e.SlotFreed(ctx, "r"); return nil })
	leave := e.Connect(ctx, &dispatch.Runner{ID: "r", MaxTurns: 1, Conn: deaf{}, Drop: func() {}})
	does("SlotFreed of a runner here", "", func() error { e.SlotFreed(ctx, "r"); return nil })
	leave()

	// The inbox.
	f := thread()
	does("ExpectSubmit", "", func() error { e.ExpectSubmit(); return nil })
	does("a row of an app", "work", row(f, "00000000-0000-4000-8000-000000000001", store.OriginApp))
	does("a row whose call waits elsewhere", "work decided", row(f, "00000000-0000-4000-8000-000000000002", store.OriginAPI))
	does("a row whose call waits here", "work", submit(f, "here", model.SubmitQueue))
	put(f, "00000000-0000-4000-8000-000000000003", store.OriginAPI)
	does("one that waits here and one that waits elsewhere", "work decided", submit(f, "here", model.SubmitQueue))
}

// clumsy is a driver that panics at the wake of one thread.
type clumsy struct {
	*queuetest.Throwaway
	woken []string
}

func (q *clumsy) Wake(_ context.Context, w driver.Wake) error {
	if w.Thread == "a" {
		panic("a mistake of the test")
	}
	q.woken = append(q.woken, w.Thread)
	return nil
}

// A mistake in one part of an announcement keeps none of the others back.
func TestMistakeInOnePartOfAnAnnouncement(t *testing.T) {
	st, q := &given{telling: telling{Store: dbtest.Open(t).Store}}, &clumsy{Throwaway: queuetest.NewThrowaway(t, queuetest.Modes[0])}
	e, err := New(st, Filled(Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1, Queue: q, Bus: "postgres"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	st.announce(t.Context(), store.Committed{Wakes: []driver.Wake{{Thread: "a"}, {Thread: "b"}}, Events: true, Deleted: true})
	if !slices.Equal(q.woken, []string{"b"}) {
		t.Errorf("woken: %q; want b", q.woken)
	}
	if got := st.told(t, e); got != "stored deleted" {
		t.Errorf("the others were told of %q; want what was stored and deleted", got)
	}
}

// A runner whose connection broke off by a mistake isn't on the list.
func TestMistakeInConnect(t *testing.T) {
	e, err := New(dbtest.Open(t).Store, Filled(Options{Workers: 1, LeaseTTL: time.Second, MaxAttempts: 1}))
	if err != nil {
		t.Fatal(err)
	}
	e.q = nil // which Connect needs once the runner is on the list
	err = pace.Caught(e.log, "connecting", func() error {
		e.Connect(t.Context(), &dispatch.Runner{ID: "r"})
		return nil
	})
	if !errors.Is(err, pace.ErrCaught) {
		t.Fatalf("Connect returned %v; the test needs a mistake", err)
	}
	if ids := e.Runners.IDs(); len(ids) != 0 {
		t.Errorf("on the list: %q; want nobody", ids)
	}
}
