package engine_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus/bustest"
	"github.com/prettysmartdev/botcore/server/internal/engine/feed"
)

// several is that many engines on one Postgres, with a bus in memory between
// them that the test can hold up. They find nothing by themselves but with the
// poll, once a second: what comes sooner came over the bus.
func several(t *testing.T, n int) ([]*rig, *bustest.Hub, []*bustest.Member) {
	t.Helper()
	t.Parallel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	hub := &bustest.Hub{}
	rigs, members := make([]*rig, n), make([]*bustest.Member, n)
	for i := range n {
		if i > 0 {
			db = db.Another(t)
		}
		members[i] = hub.Join()
		e, err := engine.New(db.Store, engine.Filled(engine.Options{LeaseTTL: time.Hour, SweepInterval: time.Hour, PollInterval: time.Second, Workers: 4,
			Bus: "nats", Carrier: members[i], Key: dbtest.Key, MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}))
		if err != nil {
			t.Fatal(err)
		}
		rigs[i] = &rig{T: t, db: db, st: db.Store, e: e}
		rigs[i].run()
	}
	for _, r := range rigs {
		await.Until(t, "the instances to hear each other", func() bool { return r.e.BusStatus().State == bus.Listening })
	}
	return rigs, hub, members
}

// run runs the engine until the test ends.
func (r *rig) run() {
	ctx, cancel := contextFor(r.T)
	r.ctx = ctx
	done := make(chan error, 1)
	go func() { done <- r.e.Run(ctx) }()
	r.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			r.Errorf("Run: %v", err)
		}
		r.e.Close()
	})
}

// in makes a thread under a scope and submits a turn for the runtime.
func (r *rig) in(scope model.Scope, runtime string) (thread, turn string) {
	r.Helper()
	th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: scope, Runtime: runtime})
	r.ok(err)
	sent, _, err := r.st.Submit(r.ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	r.ok(err)
	return th.ID, sent.Turn.ID
}

// texts are the pieces of early text that a reader has, put together.
func (s *sink) texts() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b strings.Builder
	for _, t := range s.text {
		b.WriteString(t.Text)
	}
	return b.String()
}

func (s *sink) has(text string) func() bool { return func() bool { return s.texts() == text } }

// step begins a step of the turn that the runner has.
func (r *rig) step(l model.Lease, turn, key string) {
	r.Helper()
	_, err := r.e.Turns.Begin(r.ctx, l, turn, key, model.StepSpec{Effect: model.EffectPure}, nil)
	r.ok(err)
}

// Everywhere: a reader gets the text of a step while it is written, whichever
// instance it is at, by a thread, a tree, a scope or several of them.
func TestLiveTextEverywhere(t *testing.T) {
	rigs, _, _ := several(t, 3)
	a, b, c := rigs[0], rigs[1], rigs[2]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme", "team"}, "agent")
	other, _ := a.in(model.Scope{"acme", "team"}, "nobody")
	readers := map[string]*sink{}
	for name, sel := range map[string]model.Selector{
		"thread": {Thread: thread}, "tree": {Tree: thread}, "tenant": {Under: model.Scope{"acme"}}, "scope": {Under: model.Scope{"acme", "team"}},
		"several": {AnyOf: []model.Selector{{Thread: other}, {Tree: thread}}},
		"both":    {AnyOf: []model.Selector{{Under: model.Scope{"acme"}}, {Thread: thread}}},
	} {
		for i, r := range rigs {
			readers[fmt.Sprintf("%s at %d", name, i)], _ = r.follow(sel)
		}
	}
	l := rn.assignment().Lease
	c.step(l, turn, "k")
	for i, piece := range []string{"one ", "two ", "three"} {
		c.ok(c.e.EarlyText(c.ctx, l, turn, "k", int64(len(strings.Join([]string{"one ", "two ", "three"}[:i], ""))), piece))
	}
	for name, s := range readers {
		await.Until(t, "the text for the reader by "+name, s.has("one two three"))
	}
	// And once: a reader that two labels cover has each piece one time.
	time.Sleep(100 * time.Millisecond)
	for name, s := range readers {
		if got := s.texts(); got != "one two three" {
			t.Errorf("the reader by %s has %q", name, got)
		}
	}
	// The text of a child comes to those who read its tree, under the root.
	child := b.connect("c", "child", "v1", 1)
	a.ok(a.st.Fenced(a.ctx, l, func(f store.Fenced) error {
		_, err := f.Spawn(a.ctx, store.NewChild{Turn: turn, Key: "spawn", Runtime: "child"})
		return err
	}))
	b.e.Nudge(b.ctx)
	as := child.assignment()
	b.step(as.Lease, as.Turn.ID, "k")
	b.ok(b.e.EarlyText(b.ctx, as.Lease, as.Turn.ID, "k", 0, " and the child"))
	for name, s := range readers {
		want := "one two three and the child"
		if strings.HasPrefix(name, "thread ") {
			want = "one two three"
		}
		await.Until(t, "the text of the child for the reader by "+name, s.has(want))
	}
}

// Rights: text goes to no reader whose selector doesn't cover its thread, and to
// no instance that has no reader for its tenant or its tree.
func TestLiveTextRights(t *testing.T) {
	rigs, hub, members := several(t, 3)
	a, b, c := rigs[0], rigs[1], rigs[2]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme", "team"}, "agent")
	elsewhere, _ := a.in(model.Scope{"acme", "team"}, "nobody")
	may, _ := a.follow(model.Selector{Thread: thread})
	// At a, with the one who may: the piece arrives at the instance.
	not := map[string]*sink{}
	not["another thread"], _ = a.follow(model.Selector{Thread: elsewhere})
	not["another team"], _ = a.follow(model.Selector{Under: model.Scope{"acme", "others"}})
	not["a tier below"], _ = a.follow(model.Selector{Under: model.Scope{"acme", "team", "deeper"}})
	// At b, alone: the piece doesn't even arrive.
	not["another tenant"], _ = b.follow(model.Selector{Under: model.Scope{"other"}})
	not["another tree"], _ = b.follow(model.Selector{Tree: elsewhere})
	l := rn.assignment().Lease
	c.step(l, turn, "k")
	hub.Seen()
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "secret"))
	await.Until(t, "the text for the reader who may have it", may.has("secret"))
	time.Sleep(200 * time.Millisecond)
	for name, s := range not {
		if got := s.texts(); got != "" {
			t.Errorf("the reader of %s got %q", name, got)
		}
	}
	if _, texts, _ := members[1].Got(); texts != 0 {
		t.Errorf("the instance without a reader for it got %d pieces", texts)
	}
	for _, m := range hub.Seen() {
		if !m.Text {
			continue
		}
		if m.To != 1 {
			t.Errorf("the piece went to %d instances; want the one with a reader", m.To)
		}
		// Whoever reads the bus learns no name, id or text.
		for _, plain := range []string{"secret", "acme", "team", thread, turn} {
			if strings.Contains(string(m.Data), plain) || strings.Contains(m.Tenant.String()+m.Root.String(), plain) {
				t.Errorf("a message on the bus shows %q", plain)
			}
		}
	}
}

// After the end: a piece that the bus held back until its turn was over, or its
// thread gone, reaches nobody.
func TestLiveTextAfterTheEnd(t *testing.T) {
	rigs, hub, _ := several(t, 2)
	a, c := rigs[0], rigs[1]
	rn := c.connect("r", "agent", "v1", 2)
	ended := func(s *sink) func() bool {
		return func() bool {
			for _, e := range s.types() {
				if e == model.EventTurnEnded {
					return true
				}
			}
			return false
		}
	}
	t.Run("of the turn", func(t *testing.T) {
		thread, turn := a.in(model.Scope{"acme"}, "agent")
		reader, _ := a.follow(model.Selector{Thread: thread})
		all, _ := a.follow(model.Selector{Under: model.Scope{"acme"}})
		l := rn.assignment().Lease
		c.step(l, turn, "k")
		c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "in time"))
		await.Until(t, "the piece in time", reader.has("in time"))
		hub.Hold()
		c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 7, " and late"))
		// A step that the reader's instance never saw begin, too.
		c.step(l, turn, "unseen")
		c.ok(c.e.EarlyText(c.ctx, l, turn, "unseen", 0, "late"))
		_, err := c.e.Turns.End(c.ctx, l, turn, model.TurnDone, nil, "", nil)
		c.ok(err)
		await.Until(t, "the end of the turn at the reader", ended(reader))
		await.Until(t, "the end of the turn at the other reader", ended(all))
		hub.Release()
		time.Sleep(300 * time.Millisecond)
		for _, s := range []*sink{reader, all} {
			if got := s.texts(); got != "in time" {
				t.Errorf("after the end of its turn the reader has %q", got)
			}
		}
	})
	t.Run("of the thread", func(t *testing.T) {
		thread, turn := a.in(model.Scope{"acme"}, "agent")
		all, _ := a.follow(model.Selector{Under: model.Scope{"acme"}})
		before := all.texts()
		l := rn.assignment().Lease
		c.step(l, turn, "k")
		hub.Hold()
		c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "of a thread that is gone"))
		a.ok(a.e.Delete(a.ctx, thread, true))
		// Once the reader's instance has looked at the log after the delete.
		marker := a.connect("m", "mark", "v1", 1)
		mark, _ := a.in(model.Scope{"acme"}, "mark")
		marker.assignment()
		await.Until(t, "the reader to be past the delete", func() bool {
			all.mu.Lock()
			defer all.mu.Unlock()
			for _, e := range all.got {
				if e.ThreadID == mark {
					return true
				}
			}
			return false
		})
		hub.Release()
		time.Sleep(300 * time.Millisecond)
		if got := all.texts(); got != before {
			t.Errorf("after its thread was deleted the reader has %q", got)
		}
	})
}

// Cost: however many readers an instance has, it listens once to each label, and
// to a tenant in place of its trees. Without readers, no text is sent to it.
func TestLiveTextCost(t *testing.T) {
	rigs, hub, members := several(t, 2)
	a, c := rigs[0], rigs[1]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme"}, "agent")
	l := rn.assignment().Lease
	c.step(l, turn, "k")
	hub.Seen()
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "nobody reads "))
	for _, m := range hub.Seen() {
		if m.Text && m.To != 0 {
			t.Errorf("a piece went to %d instances while nobody reads", m.To)
		}
	}
	if tenants, roots := members[0].Listens(); tenants+roots != 0 {
		t.Fatalf("without readers the instance listens to %d tenants and %d trees", tenants, roots)
	}
	const many = 10000
	sinks := make([]*sink, many)
	ctx, cancel := contextFor(t)
	for i := range sinks {
		sinks[i] = &sink{}
		sel := model.Selector{Under: model.Scope{"acme"}}
		if i%2 == 1 {
			sel = model.Selector{Thread: thread}
		}
		go func() { _ = a.e.Feed.Follow(ctx, sel, feed.Start{}, sinks[i]) }()
	}
	t.Cleanup(cancel)
	await.Until(t, "ten thousand readers to be live", func() bool {
		for _, s := range sinks {
			s.mu.Lock()
			live := s.live
			s.mu.Unlock()
			if !live {
				return false
			}
		}
		return true
	})
	if tenants, roots := members[0].Listens(); tenants != 1 || roots != 0 {
		t.Errorf("with %d readers the instance listens to %d tenants and %d trees; want the one tenant", many, tenants, roots)
	}
	wakes, texts, _ := members[0].Got()
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 13, "all read"))
	for _, s := range sinks {
		await.Until(t, "the piece at every reader", s.has("all read"))
	}
	if _, now, _ := members[0].Got(); now != texts+1 {
		t.Errorf("the piece came %d times for %d readers", now-texts, many)
	}
	// When they leave, the instance stops listening, and gets nothing more.
	cancel()
	await.Until(t, "the instance to stop listening", func() bool { tenants, roots := members[0].Listens(); return tenants+roots == 0 })
	_, texts, _ = members[0].Got()
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 21, " and gone"))
	time.Sleep(100 * time.Millisecond)
	if _, now, _ := members[0].Got(); now != texts {
		t.Errorf("%d pieces came after the last reader left", now-texts)
	}
	_ = wakes
}

// Failures: an instance that is cut off from the bus fails no call. Its readers
// get the text with the stored events, and live again when it is back.
func TestLiveTextFailures(t *testing.T) {
	rigs, _, members := several(t, 2)
	a, c := rigs[0], rigs[1]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme"}, "agent")
	reader, _ := a.follow(model.Selector{Thread: thread})
	l := rn.assignment().Lease
	c.step(l, turn, "k")
	members[0].Cut(true)
	await.Until(t, "the instance to say that it polls", func() bool { return a.e.BusStatus().State == bus.Polling })
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "lost"))
	_, err := c.e.Turns.Text(c.ctx, l, turn, "k", 0, "lost and stored")
	c.ok(err)
	await.Until(t, "the stored text, found by the poll", func() bool {
		got := reader.types()
		return len(got) > 0 && got[len(got)-1] == model.EventStepText
	})
	if got := reader.texts(); got != "" {
		t.Errorf("the reader has %q early while its instance is cut off", got)
	}
	members[0].Cut(false)
	await.Until(t, "the instance to listen again", func() bool { return a.e.BusStatus().State == bus.Listening })
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 15, " and live again"))
	await.Until(t, "the text after the bus is back", reader.has(" and live again"))
}

// Strangers: a message that no instance made, one that was changed on the way and
// one that is sent again do nothing: no reader gets text from them, and nothing
// fails.
func TestLiveTextStrangers(t *testing.T) {
	rigs, hub, _ := several(t, 2)
	a, c := rigs[0], rigs[1]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme"}, "agent")
	reader, _ := a.follow(model.Selector{Thread: thread})
	l := rn.assignment().Lease
	c.step(l, turn, "k")
	hub.Seen()
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 0, "real"))
	await.Until(t, "the real piece", reader.has("real"))
	var real bustest.Message
	for _, m := range hub.Seen() {
		if m.Text {
			real = m
		}
	}
	if real.Data == nil {
		t.Fatal("no piece of text went over the bus")
	}
	send := func(data []byte, text bool) {
		m := real
		m.From, m.Data, m.Text = nil, data, text
		hub.Inject(m)
	}
	// Made up, with the labels of the real one, so that it arrives.
	send([]byte("made up"), true)
	send(nil, true)
	send(make([]byte, 200), true)
	// Changed: every single byte of the real one, one at a time.
	for i := range real.Data {
		changed := append([]byte(nil), real.Data...)
		changed[i] ^= 1
		send(changed, true)
	}
	// Cut short, and as the other kind of message.
	send(real.Data[:len(real.Data)-1], true)
	send(real.Data, false)
	time.Sleep(200 * time.Millisecond)
	if got := reader.texts(); got != "real" {
		t.Errorf("after the messages of a stranger the reader has %q", got)
	}
	// Sent again while its step runs: the reader has it once.
	send(real.Data, true)
	c.ok(c.e.EarlyText(c.ctx, l, turn, "k", 4, " and more"))
	await.Until(t, "the next real piece", reader.has("real and more"))
	// Sent again after its turn ended: nobody gets it, also not a reader who came later.
	_, err := c.e.Turns.End(c.ctx, l, turn, model.TurnDone, nil, "", nil)
	c.ok(err)
	late, _ := a.follow(model.Selector{Thread: thread})
	await.Until(t, "the end of the turn", func() bool {
		got := reader.types()
		return len(got) > 0 && got[len(got)-1] == model.EventTurnEnded
	})
	send(real.Data, true)
	time.Sleep(200 * time.Millisecond)
	if got := reader.texts() + "|" + late.texts(); got != "real and more|" {
		t.Errorf("after a piece was sent again the readers have %q", got)
	}
	// And the instance still works.
	rn = c.connect("r2", "another", "v1", 1)
	_, next := a.in(model.Scope{"acme"}, "another")
	if got := rn.assignment(); got.Turn.ID != next {
		t.Errorf("the runner got turn %s; want %s", got.Turn.ID, next)
	}
}

// Load: a thousand steps with text at one instance, read at another. Every
// piece arrives in order, and the bus carries each once.
func TestLiveTextLoad(t *testing.T) {
	rigs, hub, members := several(t, 2)
	a, c := rigs[0], rigs[1]
	rn := c.connect("r", "agent", "v1", 1)
	thread, turn := a.in(model.Scope{"acme"}, "agent")
	reader, _ := a.follow(model.Selector{Thread: thread})
	l := rn.assignment().Lease
	const steps, pieces = 1000, 5
	hub.Seen()
	began := time.Now()
	var want strings.Builder
	for i := range steps {
		key := fmt.Sprintf("s%d", i)
		c.step(l, turn, key)
		offset := int64(0)
		for p := range pieces {
			piece := fmt.Sprintf("%d.%d ", i, p)
			c.ok(c.e.EarlyText(c.ctx, l, turn, key, offset, piece))
			offset += int64(len(piece))
			want.WriteString(piece)
		}
	}
	await.Until(t, "all the text at the other instance", func() bool { return len(reader.texts()) >= want.Len() })
	// In the order of each step. Steps are apart, so pieces of two may cross.
	reader.mu.Lock()
	next, got := map[string]int64{}, 0
	for _, p := range reader.text {
		var i, n int
		if _, err := fmt.Sscanf(p.Text, "%d.%d ", &i, &n); err != nil || p.Step != fmt.Sprintf("s%d", i) || p.Offset != next[p.Step] {
			t.Fatalf("piece %+v is out of order: step %s is at %d", p, p.Step, next[p.Step])
		}
		next[p.Step] += int64(len(p.Text))
		got += len(p.Text)
	}
	reader.mu.Unlock()
	if got != want.Len() || len(next) != steps {
		t.Errorf("the reader has %d bytes of %d steps; want %d of %d", got, len(next), want.Len(), steps)
	}
	took := time.Since(began)
	sent, bytes := 0, 0
	for _, m := range hub.Seen() {
		if m.Text {
			sent++
			bytes += len(m.Data)
		}
	}
	if _, texts, _ := members[0].Got(); sent != steps*pieces || texts != sent {
		t.Errorf("%d messages for %d pieces, and %d arrived", sent, steps*pieces, texts)
	}
	t.Logf("%d steps with %d pieces each in %v: %d messages, %d bytes on the bus for %d bytes of text (%d a piece more)",
		steps, pieces, took.Round(time.Millisecond), sent, bytes, want.Len(), (bytes-want.Len())/sent)
}

// contextFor is a context that ends with the test, or when it takes too long.
func contextFor(t *testing.T) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 4*time.Minute)
}
