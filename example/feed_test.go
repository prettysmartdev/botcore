package example_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// reader follows a set of threads and checks what it gets: every event of a
// thread, in order. It keeps the text of steps, put together from early and
// stored text.
type reader struct {
	name string
	stop context.CancelFunc
	done chan struct{}

	mu      sync.Mutex
	events  map[core.ThreadID][]core.Event
	texts   client.Texts
	text    map[string]string // by turn and step, the longest of its last attempt
	early   int
	reloads int
	live    bool
	err     error
	cursor  string
	seen    func(core.Event) // optional
}

func (e *env) read(c *client.Client, name string, sel client.Selector, from client.From, seen func(core.Event)) *reader {
	ctx, cancel := context.WithCancel(context.Background())
	r := &reader{name: name, stop: cancel, done: make(chan struct{}), events: map[core.ThreadID][]core.Event{}, text: map[string]string{}, seen: seen}
	go func() {
		defer close(r.done)
		for u, err := range c.Subscribe(sel, from).Updates(ctx) {
			r.take(u, err)
		}
	}()
	e.t.Cleanup(func() { cancel(); <-r.done })
	return r
}

func (r *reader) take(u client.Update, err error) {
	if u.Event != nil && r.seen != nil {
		r.seen(*u.Event)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			r.err = errors.Join(r.err, err)
		}
		return
	}
	r.live = r.live || u.Live
	if u.Cursor != "" {
		r.cursor = u.Cursor
	}
	if u.Reload {
		r.reloads++
	}
	if u.Text != nil {
		r.early++
	}
	if s, ok := r.texts.Add(u); ok {
		r.text[string(s.Turn)+"/"+s.StepKey] = s.Text
	}
	if ev := u.Event; ev != nil {
		log := r.events[ev.Thread]
		if len(log) > 0 && ev.Seq != log[len(log)-1].Seq+1 {
			r.err = errors.Join(r.err, fmt.Errorf("%s: thread %s: event %d comes after %d", r.name, ev.Thread, ev.Seq, log[len(log)-1].Seq))
		}
		r.events[ev.Thread] = append(log, *ev)
	}
}

// ended is how many turns the reader saw end.
func (r *reader) ended() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, log := range r.events {
		n += len(ofType(log, "turn.ended"))
	}
	return n
}

func (r *reader) isLive() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.live
}

// check compares what the reader has with the logs.
func (r *reader) check(ctx context.Context, t *testing.T, c *client.Client, threads []core.ThreadID, after int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		t.Errorf("%s: %v", r.name, r.err)
	}
	for _, th := range threads {
		log := must(readLog(ctx, c, th))(t)
		if got := r.events[th]; len(got) != len(log)-after {
			t.Errorf("%s: thread %s: %d events; want %d", r.name, th, len(got), len(log)-after)
		}
	}
}

// writer is a runtime whose turns write text for a while, in several steps.
func writer(steps, chunks int, every time.Duration) scripted {
	return scripted{name: "writer", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		for i := range steps {
			if _, err := tn.Step(ctx, fmt.Sprintf("s%d", i), runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
				for n := range chunks {
					s.Text(fmt.Sprintf("%d.%d ", i, n))
					select {
					case <-ctx.Done():
						return nil, context.Cause(ctx)
					case <-time.After(every):
					}
				}
				s.Emit("wrote", "", i)
				return i, nil
			}); err != nil {
				return err
			}
		}
		return nil
	}}
}

func written(step, chunks int) string {
	var b strings.Builder
	for n := range chunks {
		fmt.Fprintf(&b, "%d.%d ", step, n)
	}
	return b.String()
}

func threadUnder(ctx context.Context, t *testing.T, c *client.Client, runtime string, tiers ...string) core.ThreadID {
	t.Helper()
	return must(retry(ctx, func() (core.ThreadID, error) {
		return c.Create(ctx, client.NewThread{Scope: tiers, Runtime: runtime})
	}))(t)
}

// TestFailureBus kills the connections that carry the bus "postgres", again and
// again, while turns run. Readers at both instances get every stored event, in order,
// and the turns end.
func TestFailureBus(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		t.Skip("the bus goes through the database only on Postgres")
	}
	const threads, turns, steps, chunks = 12, 2, 3, 12
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	e := newEnv(t, envOptions{instances: 2, leaseTTL: 10 * time.Second, env: []string{"BOTCORE_BUS=postgres"}})
	for i := range 2 {
		e.local(i, fmt.Sprintf("r%d", i), nil, threads, writer(steps, chunks, 50*time.Millisecond))
	}
	var readers []*reader
	for i := range 2 {
		readers = append(readers, e.read(e.client(i), fmt.Sprintf("reader %d", i), client.Under("acme"), client.Now(), nil))
	}
	for _, r := range readers {
		testkit.Until(ctx, t, "the readers", r.isLive)
	}

	db := must(pgx.Connect(ctx, os.Getenv("BOTCORE_TEST_DATABASE_URL")))(t)
	defer db.Close(context.Background())
	u := must(url.Parse(e.dsn))(t)
	var killed int
	stop := make(chan struct{})
	dead := make(chan error, 1)
	go func() {
		for {
			var n int
			if err := db.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
				WHERE application_name IN ('botcore_' || md5($1) || '/listen', 'botcore_' || md5($1) || '/notify')`,
				u.Query().Get("search_path")).Scan(&n); err != nil {
				dead <- err
				return
			}
			killed += n
			select {
			case <-stop:
				dead <- nil
				return
			case <-time.After(100*time.Millisecond + rand.N(300*time.Millisecond)):
			}
		}
	}()

	c := e.client(0)
	var ids []core.ThreadID
	for i := range threads {
		th := threadUnder(ctx, t, c, "writer", "acme", fmt.Sprint(i))
		ids = append(ids, th)
		for n := range turns {
			must(c.Submit(ctx, th, client.Input{Text: "go", Key: fmt.Sprint(n)}))(t)
		}
	}
	started := time.Now()
	for _, r := range readers {
		testkit.Until(ctx, t, "the turns to end", func() bool { return r.ended() == threads*turns })
	}
	took := time.Since(started)
	close(stop)
	if err := <-dead; err != nil {
		t.Fatal(err)
	}
	for _, r := range readers {
		r.check(ctx, t, c, ids, 0)
		for k, got := range r.text {
			step, err := strconv.Atoi(k[strings.LastIndex(k, "/s")+2:])
			if want := written(step, chunks); err != nil || got != want {
				t.Errorf("%s: the text of %s is %q; want %q", r.name, k, got, want)
			}
		}
		if len(r.text) != threads*turns*steps {
			t.Errorf("%s has the text of %d steps; want %d", r.name, len(r.text), threads*turns*steps)
		}
	}
	if killed < 4 {
		t.Errorf("only %d connections were killed", killed)
	}
	t.Logf("%d connections killed in %v; early pieces: %d and %d", killed, took.Round(time.Millisecond), readers[0].early, readers[1].early)
}

// TestLiveTextAtAnotherInstance has a runner at one instance and a reader at
// another, with the default bus between them: a NATS server in each process. The
// reader gets the text of a step while it is written, as the one at the runner's
// own instance does, and both end with the same text.
func TestLiveTextAtAnotherInstance(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		t.Skip("two instances need Postgres")
	}
	const chunks = 40
	ctx := testContext(t)
	e := newEnv(t, envOptions{instances: 2})
	e.local(0, "r", nil, 1, writer(1, chunks, 50*time.Millisecond))
	c := e.client(0)
	th := threadUnder(ctx, t, c, "writer", "acme")
	far := e.read(e.client(1), "other instance", client.Thread(th), client.Now(), nil)
	near := e.read(c, "same instance", client.Thread(th), client.Now(), nil)
	testkit.Until(ctx, t, "the readers", func() bool { return far.isLive() && near.isLive() })
	turn := must(c.Submit(ctx, th, client.Input{Text: "go"}))(t).Turn
	testkit.Until(ctx, t, "the end of the turn", func() bool { return far.ended() == 1 && near.ended() == 1 })
	for _, r := range []*reader{far, near} {
		r.check(ctx, t, c, []core.ThreadID{th}, 0)
		r.mu.Lock()
		if got := r.text[string(turn)+"/s0"]; got != written(0, chunks) {
			t.Errorf("%s: the text is %q", r.name, got)
		}
		// The instances may take a moment to hear each other, so not all of them.
		if r.early < 5 {
			t.Errorf("%s got %d pieces early", r.name, r.early)
		}
		r.mu.Unlock()
	}
	t.Logf("early pieces: %d at the other instance, %d at the runner's", far.early, near.early)
}

// TestPollBus has a runner at one instance and a reader at another, with nothing
// between them but the database. The reader gets every stored event, looked up
// once a second, and the text as it is stored and never early. One at the runner's
// own instance gets it early too, as with any bus. The other tests have the default
// bus: nats on Postgres, and memory on SQLite.
func TestPollBus(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		t.Skip("two instances need Postgres")
	}
	const chunks = 40
	ctx := testContext(t)
	e := newEnv(t, envOptions{instances: 2, env: []string{"BOTCORE_BUS=poll", "BOTCORE_POLL_INTERVAL=1s"}})
	e.local(0, "r", nil, 1, writer(1, chunks, 50*time.Millisecond))
	c := e.client(0)
	th := threadUnder(ctx, t, c, "writer", "acme")
	var most atomic.Int64 // the longest that an event took from its commit
	r := e.read(e.client(1), "other instance", client.Thread(th), client.Now(), func(ev core.Event) {
		most.Store(max(most.Load(), int64(time.Since(ev.Time))))
	})
	near := e.read(c, "same instance", client.Thread(th), client.Now(), nil)
	testkit.Until(ctx, t, "the readers", func() bool { return r.isLive() && near.isLive() })
	turn := must(c.Submit(ctx, th, client.Input{Text: "go"}))(t).Turn
	testkit.Until(ctx, t, "the end of the turn", func() bool { return r.ended() == 1 && near.ended() == 1 })
	r.check(ctx, t, c, []core.ThreadID{th}, 0)
	near.check(ctx, t, c, []core.ThreadID{th}, 0)
	near.mu.Lock()
	if got := near.text[string(turn)+"/s0"]; got != written(0, chunks) || near.early == 0 {
		t.Errorf("at the runner's instance, the text is %q, with %d early pieces", got, near.early)
	}
	near.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if got := r.text[string(turn)+"/s0"]; got != written(0, chunks) {
		t.Errorf("the text is %q", got)
	}
	if n := len(ofType(r.events[th], "step.text")); n < 2 || r.early != 0 {
		t.Errorf("the text came in %d stored and %d early pieces; want several and none", n, r.early)
	}
	if took := time.Duration(most.Load()); took > 10*time.Second {
		t.Errorf("an event took %v; it is looked for every second", took)
	}
	t.Logf("an event took at most %v", time.Duration(most.Load()).Round(time.Millisecond))
}

// TestFailureReaders kills the botcore instances while turns run and readers
// follow them. Each reader connects again and goes on without a gap or a
// repeat, and so does one that starts from an old cursor.
func TestFailureReaders(t *testing.T) {
	const threads, turns = 6, 3
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	instances := 2
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		instances = 1
	}
	e := newEnv(t, envOptions{instances: instances, leaseTTL: 10 * time.Second})
	for i := range instances {
		e.local(i, fmt.Sprintf("r%d", i), nil, threads, writer(2, 10, 50*time.Millisecond))
	}
	c := e.client(0)
	var ids []core.ThreadID
	for i := range threads {
		ids = append(ids, threadUnder(ctx, t, c, "writer", "acme", fmt.Sprint(i)))
	}
	all := e.read(e.client(0), "all", client.Under("acme"), client.Now(), nil)
	tree := e.read(e.client(1), "tree", client.Tree(ids[0]), client.Beginning(), nil)
	testkit.Until(ctx, t, "the readers", func() bool { return all.isLive() && tree.isLive() })
	for _, th := range ids {
		for n := range turns {
			must(retry(ctx, func() (client.Submitted, error) {
				return c.Submit(ctx, th, client.Input{Text: "go", Key: fmt.Sprint(n)})
			}))(t)
		}
	}
	var half string
	for n := 0; all.ended() < threads*turns; n++ {
		if ctx.Err() != nil {
			t.Fatalf("%d of %d turns ended", all.ended(), threads*turns)
		}
		if n < 8 {
			e.botcores[n%instances].kill()
		}
		if all.mu.Lock(); half == "" && n > 2 {
			half = all.cursor
		}
		all.mu.Unlock()
		time.Sleep(300 * time.Millisecond)
	}
	testkit.Until(ctx, t, "the tree's reader", func() bool { return tree.ended() == turns })
	all.check(ctx, t, c, ids, 0)
	tree.check(ctx, t, c, ids[:1], 0)

	// From the cursor of a while ago, exactly what came after it.
	again := e.read(e.client(0), "again", client.Under("acme"), client.After(half), nil)
	testkit.Until(ctx, t, "the one from an old cursor", again.isLive)
	again.mu.Lock()
	defer again.mu.Unlock()
	if again.err != nil || again.reloads != 0 {
		t.Errorf("from an old cursor: %v, %d reloads", again.err, again.reloads)
	}
	for _, th := range ids {
		log := must(readLog(ctx, c, th))(t)
		if got := again.events[th]; len(got) > 0 && got[len(got)-1].Seq != log[len(log)-1].Seq {
			t.Errorf("thread %s: from an old cursor, the last event is %d; want %d", th, got[len(got)-1].Seq, log[len(log)-1].Seq)
		}
	}
}

// TestJoinInTheMiddle subscribes while a step is writing. The reader has the
// text from the start and gets the rest as it comes.
func TestJoinInTheMiddle(t *testing.T) {
	const chunks = 100
	ctx := testContext(t)
	e := newEnv(t, envOptions{})
	e.local(0, "r", nil, 1, writer(1, chunks, 50*time.Millisecond))
	c := e.client(0)
	th := threadUnder(ctx, t, c, "writer", "acme")
	first := e.read(c, "first", client.Thread(th), client.Now(), nil)
	testkit.Until(ctx, t, "the first reader", first.isLive)
	turn := must(c.Submit(ctx, th, client.Input{Text: "go"}))(t).Turn
	key := string(turn) + "/s0"
	got := func(r *reader) string {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.text[key]
	}
	testkit.Until(ctx, t, "text that is stored", func() bool { return len(got(first)) > len(written(0, 25)) })
	late := e.read(c, "late", client.Thread(th), client.Beginning(), nil)
	testkit.Until(ctx, t, "the late reader", func() bool { return late.isLive() && got(late) != "" })
	if late.ended() > 0 {
		t.Error("the step ended before the reader came")
	}
	testkit.Until(ctx, t, "the end", func() bool { return first.ended() == 1 && late.ended() == 1 })
	for _, r := range []*reader{first, late} {
		r.check(ctx, t, c, []core.ThreadID{th}, 0)
		if got(r) != written(0, chunks) {
			t.Errorf("%s: %q", r.name, got(r))
		}
		if r.early < 5 {
			t.Errorf("%s got %d pieces early", r.name, r.early)
		}
	}
}

// TestTreeOfHundredChildren follows a tree while 100 children are spawned on a
// runner with one slot. The parent parks while it waits, so its slot is free for
// them.
func TestTreeOfHundredChildren(t *testing.T) {
	const children = 100
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	e := newEnv(t, envOptions{leaseTTL: 20 * time.Second, env: []string{fmt.Sprintf("BOTCORE_TREE_CHILDREN=%d", children)}})
	var running, most atomic.Int64
	child := scripted{name: "child", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		n := running.Add(1)
		defer running.Add(-1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		_, err := tn.Step(ctx, "s", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		tn.SetResult(1)
		return err
	}}
	parent := scripted{name: "parent", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		var ids []core.ThreadID
		for i := range children {
			id, err := tn.Spawn(ctx, fmt.Sprintf("c%d", i), runtime.Child{Runtime: "child", Input: "go"})
			if err != nil {
				return err
			}
			ids = append(ids, id)
		}
		results, err := tn.Join(ctx, ids...)
		if err != nil {
			return err
		}
		sum := 0
		for _, r := range results {
			var n int
			if err := errors.Join(r.Err, json.Unmarshal(r.Result, &n)); err != nil {
				return err
			}
			sum += n
		}
		tn.SetResult(sum)
		return nil
	}}
	e.local(0, "r", nil, 1, parent, child)
	c := e.client(0)
	root := threadUnder(ctx, t, c, "parent", "acme")
	r := e.read(c, "tree", client.Tree(root), client.Beginning(), nil)
	start := time.Now()
	turn := must(c.Submit(ctx, root, client.Input{Text: "go"}))(t).Turn
	log := must(waitEnd(ctx, c, root, turn, nil))(t)
	took := time.Since(start)
	if status, data, _ := turnEnd(log, turn); status != "done" || string(data["result"]) != fmt.Sprint(children) {
		t.Fatalf("the parent ended as %s with %s; want done with %d", status, data["result"], children)
	}
	if most.Load() != 1 {
		t.Errorf("%d children ran at once in one slot", most.Load())
	}
	// A reader of the tree sees the children that were spawned after it came.
	testkit.Until(ctx, t, "the tree's events", func() bool { return r.ended() == children+1 })
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil || len(r.events) != children+1 {
		t.Errorf("the reader saw %d threads: %v", len(r.events), r.err)
	}
	t.Logf("%d children in %v", children, took.Round(time.Millisecond))
}

// TestLiveLatency measures the time from an event's storing to one reader of a
// whole tenant, while many turns run at once and write text, and that the reader
// gets every event in order. By default it is small and only prints the time,
// which says little on a machine that does other things too. BOTCORE_TEST_LOAD_TURNS
// sets the number of turns. Then there is a limit, and with 1000 or more it is
// the promise: 250 ms for 99 of 100 events.
func TestLiveLatency(t *testing.T) {
	turns, limit, measure := 100, time.Duration(0), 5*time.Second // no limit
	if v := os.Getenv("BOTCORE_TEST_LOAD_TURNS"); v != "" {
		turns = must(strconv.Atoi(v))(t)
		limit, measure = 2*time.Second, 30*time.Second
		if turns >= 1000 {
			limit = 250 * time.Millisecond
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	e := newEnv(t, envOptions{leaseTTL: 30 * time.Second})
	var enough atomic.Bool
	rt := scripted{name: "writer", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		// Steps of about 5 seconds, like the calls of a model, that write a few
		// words every quarter of a second.
		for i := 0; !enough.Load(); i++ {
			if _, err := tn.Step(ctx, fmt.Sprintf("s%d", i), runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
				for n := 0; n < 20 && !enough.Load(); n++ {
					s.Text("a few more words ")
					select {
					case <-ctx.Done():
						return nil, context.Cause(ctx)
					case <-time.After(200*time.Millisecond + rand.N(100*time.Millisecond)):
					}
				}
				s.Emit("wrote", "", i)
				return i, nil
			}); err != nil {
				return err
			}
		}
		return nil
	}}
	e.local(0, "load", nil, turns, rt)
	c := e.client(0)

	var mu sync.Mutex
	var late []time.Duration
	var measuring bool
	var started int
	var threads []core.ThreadID
	r := e.read(c, "tenant", client.Under("acme"), client.Now(), func(ev core.Event) {
		d := time.Since(ev.Time) // one clock: everything is on this host
		mu.Lock()
		defer mu.Unlock()
		if ev.Type == "turn.started" {
			started++
		}
		if measuring {
			late = append(late, d)
		}
	})
	testkit.Until(ctx, t, "the reader", r.isLive)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < turns; i += 8 {
				th, err := retry(ctx, func() (core.ThreadID, error) {
					return c.Create(ctx, client.NewThread{Scope: core.Scope{"acme", fmt.Sprint(i % 10)}, Runtime: "writer"})
				})
				if err == nil {
					mu.Lock()
					threads = append(threads, th)
					mu.Unlock()
					_, err = c.Submit(ctx, th, client.Input{Text: "go", Key: "1"})
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	testkit.Until(ctx, t, "all turns to run", func() bool { mu.Lock(); defer mu.Unlock(); return started == turns })
	mu.Lock()
	measuring = true
	mu.Unlock()
	time.Sleep(measure)
	mu.Lock()
	measuring = false
	all := slices.Clone(late)
	mu.Unlock()
	enough.Store(true)
	testkit.Until(ctx, t, "all turns to end", func() bool { return r.ended() == turns })
	r.check(ctx, t, c, threads, 0)
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(all) == 0 {
		t.Fatal("no events")
	}
	slices.Sort(all)
	at := func(q float64) time.Duration { return all[int(q*float64(len(all)-1))].Round(time.Millisecond / 10) }
	t.Logf("%d turns, %.0f events/s, %d early pieces: p50 %v, p90 %v, p99 %v, most %v",
		turns, float64(len(all))/measure.Seconds(), r.early, at(.5), at(.9), at(.99), at(1))
	if limit > 0 && at(.99) > limit {
		t.Errorf("p99 is %v; want at most %v", at(.99), limit)
	}
}
