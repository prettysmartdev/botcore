package outbox_test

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
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
)

var quiet = slog.New(slog.DiscardHandler)

// testOptions sets what a test leaves out to what botcore uses.
func testOptions(o outbox.Options) outbox.Options {
	tuned := config.Tuned()
	o.Sweep, o.Redelivery = cmp.Or(o.Sweep, time.Second), cmp.Or(o.Redelivery, time.Minute)
	o.Batch = cmp.Or(o.Batch, tuned.OutboxBatch)
	o.Retry, o.RetryMost = cmp.Or(o.Retry, tuned.OutboxRetry), cmp.Or(o.RetryMost, tuned.OutboxRetryMost)
	o.Logger = cmp.Or(o.Logger, quiet)
	return o
}

// The outbox has no value of its own.
func TestNewChecksOptions(t *testing.T) {
	for name, without := range map[string]func(*outbox.Options){
		"a sweep interval":  func(o *outbox.Options) { o.Sweep = 0 },
		"a redelivery time": func(o *outbox.Options) { o.Redelivery = 0 },
		"a batch":           func(o *outbox.Options) { o.Batch = 0 },
		"a retry":           func(o *outbox.Options) { o.Retry = 0 },
		"a longest wait":    func(o *outbox.Options) { o.RetryMost = 0 },
		"a logger":          func(o *outbox.Options) { o.Logger = nil },
	} {
		o := testOptions(outbox.Options{})
		without(&o)
		if _, err := outbox.New(nil, o); err == nil {
			t.Errorf("New accepted options without %s", name)
		}
	}
}

func TestNewChecksTargets(t *testing.T) {
	send := func(context.Context, string, driver.Job) error { return nil }
	for name, targets := range map[string][]outbox.Target{
		"no queue":       {{Name: "a", Send: send}},
		"no way to send": {{Name: "a", Queues: []string{"q"}}},
		"an empty name":  {{Name: "a", Queues: []string{""}, Send: send}},
		"a queue twice":  {{Name: "a", Queues: []string{"q", "q"}, Send: send}},
		"a shared queue": {{Name: "a", Queues: []string{"q"}, Send: send}, {Name: "b", Queues: []string{"q"}, Send: send}},
	} {
		if _, err := outbox.New(nil, testOptions(outbox.Options{Targets: targets})); err == nil || strings.HasPrefix(err.Error(), "outbox:") { // operators read it
			t.Errorf("New accepted %s", name)
		}
	}
}

// memory is an outbox without a database, for the tests of timing alone.
type memory struct {
	mu   sync.Mutex
	jobs []*entry
}

type entry struct {
	model.OutboxEntry
	due time.Time
}

func (m *memory) add(queue string, ids ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		m.jobs = append(m.jobs, &entry{OutboxEntry: model.OutboxEntry{ID: id, OutboxJob: model.OutboxJob{Queue: queue}}})
	}
}

func (m *memory) TakeOutbox(_ context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.OutboxEntry
	for _, e := range m.jobs {
		if len(out) < limit && slices.Contains(queues, e.Queue) && !e.due.After(time.Now()) {
			e.Attempts++
			e.due = time.Now().Add(redelivery)
			out = append(out, e.OutboxEntry)
		}
	}
	return out, nil
}

func (m *memory) OutboxDone(_ context.Context, done model.OutboxEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = slices.DeleteFunc(m.jobs, func(e *entry) bool { return e.ID == done.ID && e.Attempts == done.Attempts })
	return nil
}

func (m *memory) OutboxRetry(_ context.Context, again model.OutboxEntry, wait time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.jobs {
		if e.ID == again.ID && e.Attempts == again.Attempts {
			e.due = time.Now().Add(wait)
		}
	}
	return nil
}

func (m *memory) OutboxReturn(_ context.Context, back model.OutboxEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.jobs {
		if e.ID == back.ID && e.Attempts == back.Attempts {
			e.Attempts--
			e.due = time.Time{}
		}
	}
	return nil
}

func start(t *testing.T, st outbox.Store, o outbox.Options) (b *outbox.Outbox, stop func()) {
	t.Helper()
	b, err := outbox.New(st, testOptions(o))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); b.Run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return b, stop
}

// A job that isn't accepted comes again after a wait that doubles up to a
// minute, and holds nothing else up.
func TestRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &memory{}
		m.add("q", "bad", "good")
		began := time.Now()
		var tries []time.Duration
		var good time.Duration = -1
		_, stop := start(t, m, outbox.Options{Sweep: time.Second, Retry: time.Second, Targets: []outbox.Target{{
			Queues: []string{"q"},
			Send: func(_ context.Context, _ string, j driver.Job) error {
				if j.ID == "good" {
					good = time.Since(began)
					return nil
				}
				tries = append(tries, time.Since(began).Round(time.Second))
				return errors.New("no")
			}}}})
		time.Sleep(4 * time.Minute)
		stop()
		want := []time.Duration{0, 1, 3, 7, 15, 31, 63, 123, 183}
		for i := range want {
			want[i] *= time.Second
		}
		if !slices.Equal(tries, want) || good != 0 {
			t.Fatalf("tried after %v, and the other job after %s; want %v and at once", tries, good, want)
		}
	})
}

// Jobs are sent when the outbox is told of them, not with the next sweep. A
// queue without a bridge is logged once.
func TestStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &memory{}
		var logged strings.Builder
		sent := map[string]time.Time{}
		send := func(_ context.Context, queue string, _ driver.Job) error {
			sent[queue] = time.Now()
			return nil
		}
		b, stop := start(t, m, outbox.Options{Sweep: time.Hour, Logger: slog.New(slog.NewTextHandler(&logged, nil)), Targets: []outbox.Target{
			{Name: "a", Queues: []string{"q1", "q2"}, Send: send}}})
		synctest.Wait()
		m.add("q2", "x")
		m.add("nowhere", "y")
		for range 3 {
			b.Stored([]string{"nowhere", "q2"})
		}
		now := time.Now()
		synctest.Wait()
		stop()
		if len(sent) != 1 || !sent["q2"].Equal(now) {
			t.Errorf("sent %v; want q2 at once", sent)
		}
		if n := strings.Count(logged.String(), "nowhere"); n != 1 {
			t.Errorf("the queue without a bridge is in the log %d times; want once:\n%s", n, logged.String())
		}
	})
}

// A queue whose sends hang holds up no other, not even one of the same bridge,
// and its own jobs for a while only. No job counts an attempt that it didn't
// have. When the outbox stops, what it took is due at once for the next one.
func TestSendThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &memory{}
		m.add("bad", "b1", "b2", "b3", "b4", "b5")
		m.add("good", "g1")
		began := time.Now()
		var mu sync.Mutex
		tries, sent := map[string]int{}, map[string]time.Duration{}
		b, stop := start(t, m, outbox.Options{Sweep: time.Second, Retry: time.Second, Redelivery: 40 * time.Second, Targets: []outbox.Target{
			{Queues: []string{"bad", "good"}, Send: func(ctx context.Context, queue string, j driver.Job) error {
				mu.Lock()
				tries[j.ID]++
				mu.Unlock()
				if queue == "bad" {
					<-ctx.Done()
					return ctx.Err()
				}
				mu.Lock()
				sent[j.ID] = time.Since(began)
				mu.Unlock()
				return nil
			}},
		}})
		for i := range 20 { // while the other queue hangs all the time
			synctest.Wait()
			id := fmt.Sprint("late", i)
			m.add("good", id)
			at := time.Since(began)
			b.Stored([]string{"good"})
			synctest.Wait()
			mu.Lock()
			if got, ok := sent[id]; !ok || got != at {
				t.Errorf("%s was stored after %s and sent after %s", id, at, got)
			}
			mu.Unlock()
			time.Sleep(7 * time.Second)
		}
		stop()
		if len(m.jobs) != 5 || sent["g1"] != 0 {
			t.Errorf("%d jobs are left, and g1 was sent after %s", len(m.jobs), sent["g1"])
		}
		busy := 0
		for _, e := range m.jobs {
			if e.Attempts != tries[e.ID] {
				t.Errorf("%s counts %d attempts and was sent %d times", e.ID, e.Attempts, tries[e.ID])
			}
			if time.Until(e.due) > time.Minute {
				t.Errorf("%s is due in %s", e.ID, time.Until(e.due))
			}
			busy += tries[e.ID]
		}
		// Each send had 10s, and they came one after the other.
		if busy < 13 || busy > 15 {
			t.Errorf("%d sends hung in 140s; want one every 10s", busy)
		}
	})
}

// cancelling is a store that is told to stop in the middle of a write.
type cancelling struct {
	memory
	stop func()
	at   string
}

func (c *cancelling) hit(ctx context.Context, what string) error {
	if c.at == what {
		c.stop()
	}
	return ctx.Err()
}

func (c *cancelling) TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error) {
	out, _ := c.memory.TakeOutbox(ctx, queues, redelivery, limit)
	return out, c.hit(ctx, "take")
}

func (c *cancelling) OutboxRetry(ctx context.Context, e model.OutboxEntry, wait time.Duration) error {
	if err := c.hit(ctx, "retry"); err != nil {
		return err
	}
	return c.memory.OutboxRetry(ctx, e, wait)
}

// Whenever the instance is told to stop, a job it doesn't send is not left
// to wait for the redelivery time.
func TestStopWhileSettling(t *testing.T) {
	for _, at := range []string{"take", "retry"} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			c := &cancelling{stop: cancel, at: at}
			c.add("q", "x")
			b, err := outbox.New(c, testOptions(outbox.Options{Redelivery: time.Hour, Targets: []outbox.Target{{
				Queues: []string{"q"}, Send: func(context.Context, string, driver.Job) error { return errors.New("no") }}}}))
			if err != nil {
				t.Fatal(err)
			}
			b.Run(ctx)
			if due := time.Until(c.jobs[0].due); due > time.Second {
				t.Errorf("stopped at %q, the job is due in %s; want its ordinary retry at most", at, due)
			}
		})
	}
}

// rig has real entries, on a real database.
type rig struct {
	*testing.T
	db   *dbtest.DB
	l    model.Lease
	turn string
}

func newRig(t *testing.T) *rig {
	t.Helper()
	t.Parallel()
	r := &rig{T: t, db: dbtest.Open(t)}
	r.db.Exec(t, `CREATE TABLE jobs (id text PRIMARY KEY)`)
	ctx := t.Context()
	th, err := r.db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	r.ok(err)
	sent, _, err := r.db.Store.Submit(ctx, th.ID, store.Submission{})
	r.ok(err)
	l, err := r.db.Store.Claim(ctx, th.ID, "w", time.Hour)
	r.ok(err)
	r.l, r.turn = *l, sent.Turn.ID
	return r
}

func (r *rig) ok(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

func (r *rig) add(n int) {
	r.Helper()
	jobs := make([]model.OutboxJob, n)
	for i := range jobs {
		jobs[i] = model.OutboxJob{Queue: "q", Kind: fmt.Sprint(i), Data: json.RawMessage("1")}
	}
	r.ok(r.db.Store.Fenced(r.Context(), r.l, func(f store.Fenced) error { return f.Outbox(r.Context(), r.turn, jobs) }))
}

func (r *rig) counts() (stored, left int) {
	r.Helper()
	r.db.Row(r, []any{&stored, &left}, `SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM outbox)`)
	return stored, left
}

func (r *rig) empty() {
	r.Helper()
	await.Until(r, "the outbox to be empty", func() bool { _, left := r.counts(); return left == 0 })
}

// Two instances deliver from one outbox, each through a store of its own.
// Every job is sent once, although some fail at first.
func TestTwoInstances(t *testing.T) {
	r := newRig(t)
	other, err := database.Open(t.Context(), r.db.URL, database.Options{})
	r.ok(err)
	t.Cleanup(func() { _ = other.Close() })
	var mu sync.Mutex
	tries, accepted := map[string]int{}, map[string]int{}
	target := outbox.Target{Queues: []string{"q"}, Send: func(ctx context.Context, _ string, j driver.Job) error {
		mu.Lock()
		tries[j.ID]++
		fail := j.Kind[len(j.Kind)-1] == '3' && tries[j.ID] == 1
		if !fail {
			accepted[j.ID]++
		}
		mu.Unlock()
		insert := func(tx driver.Tx) error {
			err := dbtest.ExecTx(ctx, tx, `INSERT INTO jobs VALUES ($1)`, j.ID)
			if fail && err == nil {
				err = errors.New("not now")
			}
			return err
		}
		return r.db.InTx(ctx, insert)
	}}
	o := outbox.Options{Sweep: 5 * time.Millisecond, Retry: 5 * time.Millisecond, Targets: []outbox.Target{target}}
	start(t, r.db.Store, o)
	start(t, other.Store, o)
	const jobs = 60
	for range 3 {
		r.add(jobs / 3)
	}
	r.empty()
	mu.Lock()
	defer mu.Unlock()
	if stored, _ := r.counts(); stored != jobs || len(accepted) != jobs {
		t.Fatalf("%d jobs arrived and %d were sent; want %d", stored, len(accepted), jobs)
	}
	for id, n := range accepted {
		if n != 1 {
			t.Errorf("job %s was accepted %d times; want once", id, n)
		}
	}
}

// An instance dies after it took jobs: before one was sent, and after another
// was accepted. The next instance sends both, with the ids they had, once the
// first one's time is up.
func TestDeathWhileSending(t *testing.T) {
	r := newRig(t)
	r.add(2)
	const redelivery = 150 * time.Millisecond
	taken, err := r.db.Store.TakeOutbox(t.Context(), []string{"q"}, redelivery, 10)
	r.ok(err)
	took := time.Now()
	r.db.Exec(t, `INSERT INTO jobs VALUES ($1)`, taken[0].ID) // accepted, and nobody wrote that down

	var mu sync.Mutex
	var got []string
	var first time.Time
	start(t, r.db.Store, outbox.Options{Sweep: 10 * time.Millisecond, Targets: []outbox.Target{{Queues: []string{"q"},
		Send: func(ctx context.Context, _ string, j driver.Job) error {
			mu.Lock()
			defer mu.Unlock()
			if got = append(got, j.ID); len(got) == 1 {
				first = time.Now()
			}
			return r.db.InTx(ctx, func(tx driver.Tx) error {
				return dbtest.ExecTx(ctx, tx, `INSERT INTO jobs VALUES ($1) ON CONFLICT DO NOTHING`, j.ID)
			})
		}}}})
	r.empty()
	mu.Lock()
	defer mu.Unlock()
	if want := []string{taken[0].ID, taken[1].ID}; !slices.Equal(got, want) {
		t.Fatalf("sent %v; want %v", got, want)
	}
	if wait := first.Sub(took); wait < redelivery-20*time.Millisecond {
		t.Errorf("sent again after %s; want the first instance to have its %s", wait, redelivery)
	}
	if stored, _ := r.counts(); stored != 2 {
		t.Fatalf("the queue has %d jobs; want 2", stored)
	}
}

// A bridge that fails by a mistake is treated as one that didn't accept the job:
// the others of the batch are sent, and that one again.
func TestMistakeInOneJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, log := &memory{}, &strings.Builder{}
		m.add("q", "a", "b")
		var sent []string
		mistakes := 0
		b, err := outbox.New(m, testOptions(outbox.Options{Retry: time.Second, Logger: slog.New(slog.NewTextHandler(log, nil)),
			Targets: []outbox.Target{{Name: "x", Queues: []string{"q"}, Send: func(_ context.Context, _ string, j driver.Job) error {
				if j.ID == "a" && mistakes == 0 {
					mistakes++
					panic("a mistake of the test")
				}
				sent = append(sent, j.ID)
				return nil
			}}}}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		b.Run(ctx)
		if want := []string{"b", "a"}; !slices.Equal(sent, want) {
			t.Errorf("sent %v; want %v", sent, want)
		}
		if n := strings.Count(log.String(), "a mistake in botcore was caught"); n != 1 || !strings.Contains(log.String(), "job=a") {
			t.Errorf("the log says %q; want one line about the mistake, with the job", log)
		}
	})
}
