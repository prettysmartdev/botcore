package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// plainTable is a stand-in for an app's job queue: a table in botcore's
// database. It can take part in the store's transactions like pg-boss, or act
// like a queue that knows nothing of them.
type plainTable struct {
	db     *dbtest.DB
	shares bool

	mu      sync.Mutex
	refuse  int            // how many sends fail before one succeeds
	forget  int            // how many jobs come again although they were handled
	broken  int            // how many calls of Receive fail at once
	sends   map[string]int // how often each job was sent
	handled int            // how many jobs the bridge took without an error
}

func newPlainTable(t *testing.T, db *dbtest.DB, shares bool) *plainTable {
	db.Exec(t, `CREATE TABLE jobs (id text PRIMARY KEY, queue text NOT NULL, kind text NOT NULL, data text)`)
	return &plainTable{db: db, shares: shares, sends: map[string]int{}}
}

func (q *plainTable) Info() driver.BridgeInfo {
	return driver.BridgeInfo{Name: "plain table", SharesTx: q.shares}
}

var errRefused = errors.New("the queue refused")

// less counts down, and reports false at zero.
func (q *plainTable) less(n *int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if *n == 0 {
		return false
	}
	*n--
	return true
}

func (q *plainTable) Send(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error {
	q.mu.Lock()
	q.sends[j.ID]++
	q.mu.Unlock()
	put := func(tx driver.Tx) error {
		if err := dbtest.ExecTx(ctx, tx, `INSERT INTO jobs VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
			j.ID, queue, j.Kind, string(j.Data)); err != nil {
			return err
		}
		if q.less(&q.refuse) {
			return errRefused // after the write, which must not stay
		}
		return nil
	}
	if q.shares != (tx != nil) {
		return fmt.Errorf("SharesTx is %v and the transaction %v", q.shares, tx)
	}
	if q.shares {
		return put(tx)
	}
	return q.db.InTx(ctx, put)
}

func (q *plainTable) Receive(ctx context.Context, queue string, fn driver.OnJob) error {
	if q.less(&q.broken) {
		return errors.New("no connection")
	}
	for ; ctx.Err() == nil; time.Sleep(5 * time.Millisecond) {
		var err error
		if q.shares {
			err = q.db.InTx(ctx, func(tx driver.Tx) error {
				j, err := q.next(ctx, tx, queue)
				if err != nil {
					return err
				}
				if err := fn(ctx, tx, j); err != nil {
					return err
				}
				if q.less(&q.forget) {
					return nil
				}
				return dbtest.ExecTx(ctx, tx, `DELETE FROM jobs WHERE id = $1`, j.ID)
			})
		} else {
			var j driver.Job
			err = q.db.InTx(ctx, func(tx driver.Tx) (err error) { j, err = q.next(ctx, tx, queue); return err })
			if err == nil {
				err = fn(ctx, nil, j)
			}
			if err == nil && !q.less(&q.forget) {
				err = q.db.InTx(ctx, func(tx driver.Tx) error { return dbtest.ExecTx(ctx, tx, `DELETE FROM jobs WHERE id = $1`, j.ID) })
			}
		}
		if err == nil {
			q.mu.Lock()
			q.handled++
			q.mu.Unlock()
		}
	}
	return nil
}

func (q *plainTable) next(ctx context.Context, tx driver.Tx, queue string) (driver.Job, error) {
	lock := " FOR UPDATE SKIP LOCKED"
	if q.db.Pool() == nil {
		lock = ""
	}
	var j driver.Job
	var data string
	err := dbtest.RowTx(ctx, tx, []any{&j.ID, &j.Kind, &data}, `SELECT id, kind, data FROM jobs WHERE queue = $1 ORDER BY id LIMIT 1`+lock, queue)
	j.Data = json.RawMessage(data)
	return j, err
}

// bridgeRig is a database with one thread, and an app's queue beside it.
type bridgeRig struct {
	*testing.T
	db     *dbtest.DB
	q      *plainTable
	thread string
}

func eachBridge(t *testing.T, fn func(t *testing.T, r *bridgeRig)) {
	for _, shares := range []bool{true, false} {
		t.Run(fmt.Sprintf("SharesTx %v", shares), func(t *testing.T) {
			t.Parallel()
			db := dbtest.Open(t)
			th, err := db.Store.CreateThread(t.Context(), store.NewThread{Scope: model.Scope{"acme"}, Runtime: "agent"})
			if err != nil {
				t.Fatal(err)
			}
			fn(t, &bridgeRig{T: t, db: db, q: newPlainTable(t, db, shares), thread: th.ID})
		})
	}
}

func (r *bridgeRig) app() *App {
	r.Helper()
	app, err := NewApp(r.db.Store, Config{Token: testToken, LeaseTTL: 5 * time.Second, SweepInterval: 10 * time.Millisecond,
		Workers: 4, MaxAttempts: 5, MaxQueued: 100, Tree: model.DefaultTreeLimits}, AppOptions{
		Logger:  slog.New(slog.DiscardHandler),
		Bridges: []BridgeOptions{{Bridge: r.q, Receive: []string{"in"}, Send: []string{"out"}}}})
	if err != nil {
		r.Fatal(err)
	}
	return app
}

// run runs an instance until the returned function is called.
func (r *bridgeRig) run(app *App) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			r.Errorf("Run: %v", err)
		}
	})
	r.Cleanup(stop)
	return stop
}

func (r *bridgeRig) put(id, data string) {
	r.Helper()
	r.db.Exec(r, `INSERT INTO jobs VALUES ($1, 'in', '', $2)`, id, data)
}

func (r *bridgeRig) data(text string) string {
	raw, _ := json.Marshal(TurnJob{Thread: r.thread, Input: []model.Message{{Role: "user", Text: text}}})
	return string(raw)
}

func (r *bridgeRig) count(query string) (n int) {
	r.Helper()
	r.db.Row(r, []any{&n}, query)
	return n
}

func (r *bridgeRig) eventually(what string, ok func() bool) {
	r.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.Fatalf("timed out waiting until %s", what)
		}
	}
}

// worker is a runner that ends each turn, and has it send its input on.
type worker struct {
	c  *Commands
	id Identity
}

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
		var e *Error
		if a, e = w.c.EndTurn(ctx, w.id, lease, a.Turn.ID, TurnEnd{Status: model.TurnDone,
			Outbox: []model.OutboxJob{{Queue: "out", Kind: "done", Data: data}}}); e != nil {
			return
		}
	}
	_, _ = w.c.SaveRefs(ctx, w.id, lease, nil, true, "")
}

func (r *bridgeRig) worker(app *App) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	id := testIdentity(r.T)
	go func() {
		defer close(done)
		_ = app.Commands.Work(ctx, id, RunnerHello{RunnerID: "r1", MaxTurns: 2, Runtimes: map[string]RuntimeInfo{"agent": {}}},
			worker{c: app.Commands, id: id})
	}()
	r.Cleanup(func() { cancel(); <-done })
}

// Jobs of the app become turns, and each turn sends the app a job.
func TestBridge(t *testing.T) {
	eachBridge(t, func(t *testing.T, r *bridgeRig) {
		r.q.refuse, r.q.forget, r.q.broken = 2, 1, 1
		for i := range 3 {
			r.put(fmt.Sprint("job", i), r.data(fmt.Sprint("hello ", i)))
		}
		app := r.app()
		r.run(app)
		r.worker(app)
		r.eventually("three jobs are back", func() bool {
			return r.count(`SELECT count(*) FROM jobs WHERE queue = 'out'`) == 3 && r.count(`SELECT count(*) FROM outbox`) == 0
		})
		if n := r.count(`SELECT count(*) FROM turns`); n != 3 {
			t.Errorf("%d turns for three jobs, one of which came twice", n)
		}
		for i := range 3 {
			var key, data string
			r.db.Row(t, []any{&key}, `SELECT key FROM turns WHERE n = $1`, i+1)
			r.db.Row(t, []any{&data}, `SELECT data FROM jobs WHERE queue = 'out' AND kind = 'done' AND data LIKE $1`, fmt.Sprintf("%%hello %d%%", i))
			var in []model.Message
			if err := json.Unmarshal([]byte(data), &in); err != nil || key != fmt.Sprint("job", i) ||
				!reflect.DeepEqual(in, []model.Message{{Role: "user", Text: fmt.Sprint("hello ", i)}}) {
				t.Errorf("turn %d has key %s and sent %s, %v; want the job's ID and input", i+1, key, data, err)
			}
		}
	})
}

// A job whose transaction is rolled back leaves no turn. It comes again, and
// then it does.
func TestBridgeRollback(t *testing.T) {
	eachBridge(t, func(t *testing.T, r *bridgeRig) {
		if !r.q.shares {
			t.Skip("the turn is committed on its own")
		}
		in := &bridges{cmds: r.app().Commands}
		job := driver.Job{ID: "job", Data: json.RawMessage(r.data("hello"))}
		for _, end := range []error{errRefused, nil} {
			err := r.db.InTx(t.Context(), func(tx driver.Tx) error {
				if err := in.submit(t.Context(), tx, job); err != nil {
					return err
				}
				return end
			})
			if !errors.Is(err, end) {
				t.Fatal(err)
			}
			want := 1
			if end != nil {
				want = 0
			}
			if n := r.count(`SELECT count(*) FROM turns`); n != want {
				t.Fatalf("%d turns after the transaction ended with %v; want %d", n, end, want)
			}
		}
	})
}

// A job that can't become a turn stays the app's: it is not taken from the
// queue, and those of other queues go on.
func TestBridgeRefusesJobs(t *testing.T) {
	r := func(id, data string) error {
		return (&bridges{}).submit(t.Context(), nil, driver.Job{ID: id, Data: json.RawMessage(data)})
	}
	for name, err := range map[string]error{
		"no id":   r("", `{"thread_id":"x","input":[{"role":"user","text":"hi"}]}`),
		"no JSON": r("j", `hello`), "no data": r("j", ``), "a wrong type": r("j", `{"thread_id":7}`),
	} {
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeInvalid {
			t.Errorf("a job with %s: %v; want CodeInvalid", name, err)
		}
	}
	eachBridge(t, func(t *testing.T, r *bridgeRig) {
		app := r.app()
		r.put("bad", `{"thread_id":"`+r.thread+`","input":[]}`)
		stop := r.run(app)
		time.Sleep(50 * time.Millisecond)
		stop()
		if jobs, turns := r.count(`SELECT count(*) FROM jobs`), r.count(`SELECT count(*) FROM turns`); jobs != 1 || turns != 0 {
			t.Errorf("%d jobs and %d turns; want the job where it was", jobs, turns)
		}
	})
}

// The process dies after the turn's end is committed and before its job is
// out. Another process sends it.
func TestBridgeDeath(t *testing.T) {
	eachBridge(t, func(t *testing.T, r *bridgeRig) {
		id := testIdentity(t)
		ctx := t.Context()
		sent, err := r.db.Store.Submit(ctx, r.thread, store.Submission{})
		if err != nil {
			t.Fatal(err)
		}
		l, err := r.db.Store.Claim(ctx, r.thread, "r1", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.db.Store.Fenced(ctx, *l, func(f store.Fenced) error {
			_, err := f.StartTurn(ctx, sent.Turn.ID, "", model.Capabilities{})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		// The first process commits and never gets to run its outbox.
		if _, e := r.app().Commands.EndTurn(ctx, id, *l, sent.Turn.ID, TurnEnd{Status: model.TurnDone,
			Outbox: []model.OutboxJob{{Queue: "out", Kind: "done", Data: json.RawMessage("1")}}}); e != nil {
			t.Fatal(e)
		}
		var job string
		r.db.Row(t, []any{&job}, `SELECT job_id FROM outbox`)

		// The second can't deliver before it dies either.
		r.q.refuse = 1 << 30
		stop := r.run(r.app())
		tries := func() int {
			r.q.mu.Lock()
			defer r.q.mu.Unlock()
			return r.q.sends[job]
		}
		r.eventually("the job was refused twice", func() bool { return tries() >= 2 })
		stop()
		if n := r.count(`SELECT count(*) FROM jobs`); n != 0 {
			t.Fatalf("a send that failed left %d jobs", n)
		}
		r.q.mu.Lock()
		r.q.refuse = 0
		r.q.mu.Unlock()

		r.run(r.app())
		r.eventually("the job is out", func() bool { return r.count(`SELECT count(*) FROM outbox`) == 0 })
		var got string
		r.db.Row(t, []any{&got}, `SELECT id FROM jobs WHERE queue = 'out' AND kind = 'done' AND data = '1'`)
		if len(r.q.sends) != 1 || !strings.EqualFold(got, job) {
			t.Fatalf("job %s arrived as %s, after sends %v; want one ID throughout", job, got, r.q.sends)
		}
	})
}

func TestCheckBridges(t *testing.T) {
	q := &plainTable{}
	for name, all := range map[string][]BridgeOptions{
		"no driver":     {{Receive: []string{"in"}}},
		"no queues":     {{Bridge: q}},
		"a queue twice": {{Bridge: q, Send: []string{"out"}}, {Bridge: q, Send: []string{"out"}}},
	} {
		if _, err := NewApp(nil, Config{Token: testToken, LeaseTTL: time.Second, SweepInterval: time.Second, Workers: 1,
			MaxAttempts: 1, MaxQueued: 1, Tree: model.DefaultTreeLimits}, AppOptions{Bridges: all}); err == nil {
			t.Errorf("NewApp accepted a bridge with %s", name)
		}
	}
}
