// Package bridgetest is the bridge suite: what botcore needs of every
// driver.Bridge, checked with a botcore that receives and sends through it. The
// module of a bridge runs it from a test:
//
//	func TestBridge(t *testing.T) {
//		bridgetest.Run(t, func(t *testing.T, databaseURL string) (driver.Bridge, bridgetest.App) { ... })
//	}
//
// Each test has a store with a database of its own: a schema in the Postgres
// that BOTCORE_TEST_DATABASE_URL names, or a SQLite file if that is not set.
// Only tests may import this package.
package bridgetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// maxQueued is the limit on a thread's queue.
const maxQueued = 20

// Queues are the names of the queues that the suite uses.
var Queues = []string{"in", "other", "out"}

// App is the app's side of its queues, which the suite uses without the bridge.
type App interface {
	// Put queues a job for the bridge to receive, and returns the ID that the
	// bridge will give it.
	Put(ctx context.Context, queue string, data json.RawMessage) (id string, err error)
	// Jobs lists the jobs that wait in a queue for the app's workers, each with
	// the ID that the bridge was given.
	Jobs(ctx context.Context, queue string) ([]driver.Job, error)
}

// Open returns the bridge to test, and the app's side of the same queues. The
// URL names the test's database, in the form that BOTCORE_DATABASE_URL has. It
// already has botcore's tables. Those of the queue may go beside them, and have
// to if the bridge shares the store's transaction. Open can skip a test on a
// database that the bridge doesn't support.
type Open func(t *testing.T, databaseURL string) (driver.Bridge, App)

// Run runs the suite.
func Run(t *testing.T, open Open) {
	for _, tc := range []struct {
		name string
		fn   func(*suite)
	}{
		{"BothWaysInOrder", testBothWays},
		{"FailedJobComesAgain", testFailedJob},
		{"RepeatedJobIsOneTurn", testRepeatedJob},
		{"SameIDInTwoQueues", testSameID},
		{"RefusedJobIsNoTurn", testRefusedJob},
		{"JobIntoAFullQueueRuns", testFullQueue},
		{"FailedSendIsRepeated", testFailedSend},
		{"AnotherInstanceSends", testAnotherInstance},
		{"SendTwice", testSendTwice},
		{"StopsWithItsContext", testStop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			t.Cleanup(cancel)
			s := &suite{T: t, ctx: ctx, db: dbtest.Open(t)}
			b, app := open(t, s.db.URL)
			s.b, s.app = &watched{Bridge: b, t: t}, app
			th, err := s.db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtimeName})
			s.ok(err)
			s.thread = th.ID
			tc.fn(s)
		})
	}
}

const runtimeName = "agent"

// errStaged is a failure that a test asked for.
var errStaged = errors.New("bridgetest: staged failure")

// watched is the bridge under test. It checks what goes through and fails
// where a test says so. The functions are set before the bridge is used.
type watched struct {
	driver.Bridge
	t *testing.T

	// job stands in for the botcore's OnJob, which it gets as fn.
	job func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error
	// sent is called after each Send of the bridge, with the number of the try
	// for this job and what Send returned, and returns what botcore sees.
	sent func(try int, err error) error
	// refuse is called before each Send. An error keeps it from the bridge.
	refuse func(try int) error

	mu   sync.Mutex
	sees map[string]int // how often each job was sent
}

func (w *watched) Receive(ctx context.Context, queue string, fn driver.OnJob) error {
	return w.Bridge.Receive(ctx, queue, func(ctx context.Context, tx driver.Tx, j driver.Job) error {
		if w.job != nil {
			return w.job(ctx, tx, j, fn)
		}
		return fn(ctx, tx, j)
	})
}

func (w *watched) Send(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error {
	if shares := w.Info().SharesTx; shares != (tx != nil) {
		w.t.Errorf("Send with the transaction %v, and SharesTx is %v", tx, shares)
	}
	w.mu.Lock()
	if w.sees == nil {
		w.sees = map[string]int{}
	}
	w.sees[j.ID]++
	try := w.sees[j.ID]
	w.mu.Unlock()
	if w.refuse != nil {
		if err := w.refuse(try); err != nil {
			return err
		}
	}
	err := w.Bridge.Send(ctx, tx, queue, j)
	if w.sent != nil {
		return w.sent(try, err)
	}
	return err
}

// tries returns how often each job was sent.
func (w *watched) tries() map[string]int {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]int{}
	for id, n := range w.sees {
		out[id] = n
	}
	return out
}

type suite struct {
	*testing.T
	ctx    context.Context
	db     *dbtest.DB
	b      *watched
	app    App
	thread string
}

func (t *suite) ok(err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// instance builds a botcore with the bridge.
func (t *suite) instance() *command.App {
	t.Helper()
	app, err := command.NewApp(t.db.Store, command.Config{Token: "bridgetest", LeaseTTL: time.Minute,
		SweepInterval: 20 * time.Millisecond, Workers: 2, MaxAttempts: 5, MaxQueued: maxQueued, Tree: model.DefaultTreeLimits},
		command.AppOptions{Logger: slog.New(slog.DiscardHandler),
			Bridges: []command.BridgeOptions{{Bridge: t.b, Receive: Queues[:2], Send: Queues[2:]}}})
	t.ok(err)
	return app
}

// run runs an instance until the returned function is called.
func (t *suite) run(app *command.App) (stop func()) {
	ctx, cancel := context.WithCancel(t.ctx)
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the bridge did not stop after its context ended")
		}
	})
	t.Cleanup(stop)
	return stop
}

func (t *suite) data(text string) json.RawMessage {
	raw, err := json.Marshal(command.TurnJob{Thread: t.thread, Input: []model.Message{{Role: "user", Text: text}}})
	t.ok(err)
	return raw
}

func (t *suite) put(queue string, data json.RawMessage) string {
	t.Helper()
	id, err := t.app.Put(t.ctx, queue, data)
	t.ok(err)
	if id == "" {
		t.Fatal("App.Put returned no ID")
	}
	return id
}

func (t *suite) jobs(queue string) []driver.Job {
	t.Helper()
	jobs, err := t.app.Jobs(t.ctx, queue)
	t.ok(err)
	return jobs
}

func (t *suite) count(query string, args ...any) (n int) {
	t.Helper()
	t.db.Row(t, []any{&n}, query, args...)
	return n
}

func (t *suite) key(queue, id string) string { return model.JobKey(t.b.Info().Name, queue, id) }

// turns counts the turns and what is about to be one.
func (t *suite) turns() int {
	t.Helper()
	return t.count(`SELECT (SELECT count(*) FROM turns) + (SELECT count(*) FROM inbox WHERE decided_at IS NULL)`)
}

// waiting counts the jobs in the outbox.
func (t *suite) waiting() int { t.Helper(); return t.count(`SELECT count(*) FROM outbox`) }

func (t *suite) eventually(what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(45 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// worker is a runner that ends each turn and sends its input to the app.
type worker struct{ c *command.Commands }

func (w worker) Send(_ context.Context, work dispatch.Work) error {
	if a := work.Assignment; a != nil {
		go w.turns(a)
	}
	return nil
}

// turns runs a thread's turns. A failure shows as a job that never arrives.
func (w worker) turns(a *turn.Assignment) {
	ctx := context.Background()
	var lease model.Lease
	for a != nil {
		lease = a.Lease
		data, _ := json.Marshal(a.Turn.Input)
		var e *command.Error
		if a, e = w.c.EndTurn(ctx, command.Local(), lease, a.Turn.ID, command.TurnEnd{Status: model.TurnDone,
			Outbox: []model.OutboxJob{{Queue: "out", Kind: "done", Data: data}}}); e != nil {
			return
		}
	}
	_, _ = w.c.SaveRefs(ctx, command.Local(), lease, nil, true, "")
}

// work connects a worker to an instance.
func (t *suite) work(app *command.App) {
	ctx, cancel := context.WithCancel(t.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = app.Commands.Work(ctx, command.Local(), command.RunnerHello{RunnerID: "r1", MaxTurns: 2,
			Runtimes: map[string]command.RuntimeInfo{runtimeName: {}}}, worker{app.Commands})
	}()
	t.Cleanup(func() { cancel(); <-done })
}

// endTurn ends a turn that sends the app one job, through an instance that
// never runs, and returns the job's ID.
func (t *suite) endTurn() string {
	t.Helper()
	sent, err := t.db.Store.Submit(t.ctx, t.thread, store.Submission{})
	t.ok(err)
	l, err := t.db.Store.Claim(t.ctx, t.thread, "r1", time.Minute)
	t.ok(err)
	if l == nil {
		t.Fatal("the thread can't be claimed")
	}
	t.ok(t.db.Store.Fenced(t.ctx, *l, func(f store.Fenced) error {
		_, err := f.StartTurn(t.ctx, sent.Turn.ID, "", model.Capabilities{})
		return err
	}))
	if _, e := t.instance().Commands.EndTurn(t.ctx, command.Local(), *l, sent.Turn.ID, command.TurnEnd{Status: model.TurnDone,
		Outbox: []model.OutboxJob{{Queue: "out", Kind: "done", Data: json.RawMessage("1")}}}); e != nil {
		t.Fatal(e)
	}
	var id string
	t.db.Row(t, []any{&id}, `SELECT job_id FROM outbox`)
	return id
}

// arrived checks that the app has the one job of endTurn: once where the bridge
// shares the transaction, and else with one ID however often it is there.
func (t *suite) arrived(id string) {
	t.Helper()
	t.eventually("the outbox is empty", func() bool { return t.waiting() == 0 })
	jobs := t.jobs("out")
	if len(jobs) == 0 || len(jobs) > 1 && t.b.Info().SharesTx {
		t.Fatalf("the app has %d jobs; want one", len(jobs))
	}
	for _, j := range jobs {
		if j.ID != id || j.Kind != "done" || !sameJSON(j.Data, json.RawMessage("1")) {
			t.Fatalf("the app has job %q %q %s; want %q %q 1", j.ID, j.Kind, j.Data, id, "done")
		}
	}
}

// sameJSON compares values, because a queue may store JSON in its own form.
func sameJSON(a, b json.RawMessage) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// Jobs of the app become turns in their order, with the job's ID in the key,
// and each turn sends the app a job.
func testBothWays(t *suite) {
	const n = 5
	var ids []string
	for i := range n {
		ids = append(ids, t.put("in", t.data(fmt.Sprint("hello ", i))))
	}
	app := t.instance()
	t.run(app)
	t.work(app)
	t.eventually("the jobs are back", func() bool { return len(t.jobs("out")) >= n && t.waiting() == 0 })
	if got := t.turns(); got != n {
		t.Errorf("%d turns for %d jobs", got, n)
	}
	back := t.jobs("out")
	for i, id := range ids {
		var key string
		t.db.Row(t, []any{&key}, `SELECT key FROM turns WHERE n = $1`, i+1)
		if want := t.key("in", id); key != want {
			t.Errorf("turn %d has the key %q; want that of its job, %q", i+1, key, want)
		}
		want, found := json.RawMessage(fmt.Sprintf(`[{"role":"user","text":"hello %d"}]`, i)), 0
		for _, j := range back {
			if sameJSON(j.Data, want) && j.Kind == "done" {
				found++
			}
		}
		if found != 1 {
			t.Errorf("the app has %d jobs of kind done with %s; want one", found, want)
		}
	}
	t.eventually("the jobs are gone from their queue", func() bool { return len(t.jobs("in")) == 0 })
}

// botcore fails after it has added the turn. In a shared transaction that
// leaves no turn. The same job comes again, and then there is one.
func testFailedJob(t *suite) {
	id := t.put("in", t.data("hello"))
	var mu sync.Mutex
	var seen []string
	var shared bool
	var between int
	t.b.job = func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, j.ID)
		if len(seen) == 2 {
			// On a connection of its own, so it sees what is committed.
			between, shared = t.turns(), tx != nil
		}
		if err := fn(ctx, tx, j); err != nil {
			return err
		}
		if len(seen) == 1 {
			return errStaged
		}
		return nil
	}
	stop := t.run(t.instance())
	t.eventually("the job has left its queue", func() bool {
		mu.Lock()
		tries := len(seen)
		mu.Unlock()
		return tries >= 2 && len(t.jobs("in")) == 0
	})
	stop()
	for _, s := range seen {
		if s != id {
			t.Errorf("the job came with the IDs %q; want %q each time", seen, id)
			break
		}
	}
	if want := map[bool]int{true: 0, false: 1}[shared]; between != want {
		t.Errorf("there were %d turns after the failure; want %d", between, want)
	}
	if n := t.turns(); n != 1 {
		t.Errorf("%d turns for one job", n)
	}
}

// A job that is delivered twice is one turn.
func testRepeatedJob(t *suite) {
	t.put("in", t.data("hello"))
	t.b.job = func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error {
		if err := fn(ctx, tx, j); err != nil {
			return err
		}
		return fn(ctx, tx, j)
	}
	t.run(t.instance())
	t.eventually("the job has left its queue", func() bool { return t.turns() > 0 && len(t.jobs("in")) == 0 })
	if n := t.turns(); n != 1 {
		t.Errorf("%d turns for one job", n)
	}
}

// An ID is unique in one queue only. Two queues may have a job with the same
// one for the same thread, and a client may use it as a key.
func testSameID(t *suite) {
	_, err := t.db.Store.Submit(t.ctx, t.thread, store.Submission{Key: "42"})
	t.ok(err)
	t.b.job = func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error {
		j.ID = "42"
		return fn(ctx, tx, j)
	}
	for _, q := range Queues[:2] {
		t.put(q, t.data("from "+q))
	}
	t.run(t.instance())
	t.eventually("the jobs have left their queues", func() bool { return len(t.jobs("in"))+len(t.jobs("other")) == 0 })
	for _, q := range Queues[:2] {
		t.eventually("the job from the queue "+q+" is a turn", func() bool {
			return t.count(`SELECT count(*) FROM turns WHERE key = $1`, t.key(q, "42")) == 1
		})
	}
	if n := t.turns(); n != 3 {
		t.Errorf("%d turns; want the client's and one for each queue", n)
	}
}

// The thread's queue fills up after a job was added in its transaction and before
// that is committed. The job has left its queue, so its turn has to run.
func testFullQueue(t *suite) {
	if t.db.Pool() == nil {
		t.Skip("nothing is stored while a transaction is open")
	}
	id := t.put("in", t.data("hello"))
	var fill sync.Once
	t.b.job = func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error {
		if err := fn(ctx, tx, j); err != nil {
			return err
		}
		if tx != nil {
			fill.Do(func() {
				for range maxQueued {
					if _, err := t.db.Store.Submit(ctx, t.thread, store.Submission{MaxQueued: maxQueued}); err != nil {
						t.Errorf("filling the queue: %v", err)
						return
					}
				}
			})
		}
		return nil
	}
	app := t.instance()
	t.run(app)
	status := func(s string) bool {
		return t.count(`SELECT count(*) FROM turns WHERE key = $1 AND status = $2`, t.key("in", id), s) == 1
	}
	t.eventually("the job is a turn", func() bool { return status("queued") })
	t.work(app)
	t.eventually("the job's turn has run", func() bool { return status("done") })
}

// A job that can't become a turn is refused, and other queues go on.
func testRefusedJob(t *suite) {
	bad := t.put("in", json.RawMessage(`{"thread_id":"`+t.thread+`","input":[]}`))
	good := t.put("other", t.data("hello"))
	refused := make(chan struct{})
	var once sync.Once
	t.b.job = func(ctx context.Context, tx driver.Tx, j driver.Job, fn driver.OnJob) error {
		err := fn(ctx, tx, j)
		if j.ID == bad {
			if err == nil {
				t.Error("the bad job was accepted")
			}
			once.Do(func() { close(refused) })
		}
		return err
	}
	t.run(t.instance())
	select {
	case <-refused:
	case <-t.ctx.Done():
		t.Fatal("the bad job never came")
	}
	t.eventually("the good job is a turn", func() bool { return t.count(`SELECT count(*) FROM turns WHERE key = $1`, t.key("other", good)) == 1 })
	if n := t.turns(); n != 1 {
		t.Errorf("%d turns; want none for the bad job", n)
	}
}

// Each job is refused once, and once the answer is lost after the bridge
// took it.
func testFailedSend(t *suite) {
	id := t.endTurn()
	t.b.refuse = func(try int) error {
		if try == 1 {
			return errStaged
		}
		return nil
	}
	t.b.sent = func(try int, err error) error {
		if try == 2 {
			return errors.Join(errStaged, err)
		}
		return err
	}
	t.run(t.instance())
	t.arrived(id)
	if tries := t.b.tries(); len(tries) != 1 || tries[id] != 3 {
		t.Errorf("sends by ID: %v; want three of %s", tries, id)
	}
}

// One instance commits a job and is gone, and another can't deliver it. A
// third one does, with the same ID.
func testAnotherInstance(t *suite) {
	id := t.endTurn()
	var mu sync.Mutex
	down := true
	t.b.refuse = func(int) error {
		mu.Lock()
		defer mu.Unlock()
		if down {
			return errStaged
		}
		return nil
	}
	stop := t.run(t.instance())
	t.eventually("the job was refused twice", func() bool { return t.b.tries()[id] >= 2 })
	stop()
	if n := len(t.jobs("out")); n != 0 || t.waiting() != 1 {
		t.Fatalf("the app has %d jobs and %d wait; want the one to wait", n, t.waiting())
	}
	mu.Lock()
	down = false
	mu.Unlock()
	t.run(t.instance())
	t.arrived(id)
	if tries := t.b.tries(); len(tries) != 1 {
		t.Errorf("sends by ID: %v; want one ID", tries)
	}
}

// Without the bridge's engine: what Send stores goes with its transaction, and
// where there is none, a repeat is no error. It would be repeated for good.
func testSendTwice(t *suite) {
	b := t.b.Bridge
	j := driver.Job{ID: "01890a5d-ac96-774b-bcce-b302099a8057", Kind: "done", Data: json.RawMessage("1")}
	if b.Info().SharesTx {
		for _, end := range []error{errStaged, nil} {
			if err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
				if err := b.Send(t.ctx, tx, "out", j); err != nil {
					return err
				}
				return end
			}); !errors.Is(err, end) {
				t.Fatal(err)
			}
			if n, want := len(t.jobs("out")), map[bool]int{true: 1, false: 0}[end == nil]; n != want {
				t.Fatalf("the app has %d jobs after the transaction ended with %v; want %d", n, end, want)
			}
		}
		return
	}
	for range 2 {
		t.ok(b.Send(t.ctx, nil, "out", j))
	}
	t.arrived(j.ID)
}

// Receive returns once its context ends, and not before the call it made has.
func testStop(t *suite) {
	t.put("in", t.data("hello"))
	began := make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	inside := 0
	add := func(n int) { mu.Lock(); defer mu.Unlock(); inside += n }
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = t.b.Bridge.Receive(ctx, "in", func(ctx context.Context, _ driver.Tx, _ driver.Job) error {
			add(1)
			defer add(-1)
			once.Do(func() { close(began) })
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			return ctx.Err()
		})
	}()
	select {
	case <-began:
	case <-done:
		t.Fatal("Receive returned before its context ended")
	case <-t.ctx.Done():
		t.Fatal("the job never came")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("Receive did not return after its context ended")
	}
	mu.Lock()
	defer mu.Unlock()
	if inside != 0 {
		t.Fatal("Receive returned while a call it made was running")
	}
}
