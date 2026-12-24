package turn_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

const (
	runtimeName = "agent"
	waitRetry   = 123 * time.Millisecond
	maxAttempts = 3
	holdLimit   = time.Hour
)

// full is a runtime with every capability the engine asks about.
var full = &turn.Runtime{Version: "v1", Caps: model.Capabilities{Replay: true, Steer: true, Park: true}}

// bare is one with none.
var bare = &turn.Runtime{Version: "v1"}

// rig is a turn engine on a Postgres schema of its own.
type rig struct {
	*testing.T
	ctx   context.Context
	pool  *pgxpool.Pool
	st    store.Store
	turns *turn.Turns
}

func newRig(t *testing.T) *rig {
	t.Helper()
	return newRigWith(t, model.DefaultTreeLimits)
}

func newRigWith(t *testing.T, limits model.TreeLimits) *rig {
	t.Helper()
	t.Parallel()
	url := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
			t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
		}
		t.Skip("set BOTCORE_TEST_DATABASE_URL to run the tests that need Postgres")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + strings.ToLower(rand.Text())
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(context.Background(), `CREATE SCHEMA `+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DROP SCHEMA `+name+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	if err := schema.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	st := postgres.New(pool)
	turns, err := turn.New(st, turn.Options{LeaseTTL: time.Minute, MaxAttempts: maxAttempts, Tree: limits, WaitRetry: waitRetry,
		HoldLimit: holdLimit})
	if err != nil {
		t.Fatal(err)
	}
	return &rig{T: t, ctx: ctx, pool: pool, st: st, turns: turns}
}

func (r *rig) ok(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

func (r *rig) is(err, want error) {
	r.Helper()
	if !errors.Is(err, want) {
		r.Fatalf("got error %v; want %v", err, want)
	}
}

func (r *rig) equal(got, want any) {
	r.Helper()
	if !reflect.DeepEqual(got, want) {
		r.Fatalf("got %+v; want %+v", got, want)
	}
}

// sameJSON compares by meaning, because Postgres reformats JSON.
func (r *rig) sameJSON(got json.RawMessage, want string) {
	r.Helper()
	var g, w any
	r.ok(json.Unmarshal([]byte(want), &w))
	if err := json.Unmarshal(got, &g); err != nil || !reflect.DeepEqual(g, w) {
		r.Fatalf("got JSON %q; want %s", got, want)
	}
}

func (r *rig) thread() string {
	r.Helper()
	th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtimeName})
	r.ok(err)
	return th.ID
}

func (r *rig) submit(thread string) string {
	r.Helper()
	sent, err := r.st.Submit(r.ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	r.ok(err)
	return sent.Turn.ID
}

func (r *rig) cancel(turnID string) {
	r.Helper()
	_, err := r.st.Cancel(r.ctx, store.CancelTarget{Turn: turnID})
	r.ok(err)
}

func (r *rig) answer(thread, turnID, key, answer string) {
	r.Helper()
	first, err := r.st.Answer(r.ctx, thread, turnID, key, json.RawMessage(answer))
	r.ok(err)
	r.equal(first, true)
}

// claim takes a thread that must be claimable.
func (r *rig) claim(thread, owner string) model.Lease {
	r.Helper()
	l, err := r.st.Claim(r.ctx, thread, owner, time.Minute)
	r.ok(err)
	if l == nil {
		r.Fatalf("thread %s is not claimable", thread)
	}
	return *l
}

// lose lets a thread's lease run out and claims it for another owner.
func (r *rig) lose(thread, next string) model.Lease {
	r.Helper()
	r.expire(thread)
	return r.claim(thread, next)
}

func (r *rig) advance(l model.Lease, rt *turn.Runtime) *turn.Assignment {
	r.Helper()
	a, err := r.turns.Advance(r.ctx, l, rt)
	r.ok(err)
	return a
}

// settle advances and fails if that starts a turn.
func (r *rig) settle(l model.Lease, rt *turn.Runtime) {
	r.Helper()
	if a := r.advance(l, rt); a != nil {
		r.Fatalf("Advance started %+v; want nothing started", a)
	}
}

// run starts the thread's next turn, which must be the one given.
func (r *rig) run(l model.Lease, rt *turn.Runtime, turnID string) *turn.Assignment {
	r.Helper()
	a := r.advance(l, rt)
	if a == nil {
		r.Fatal("Advance released the thread; want an assignment")
	}
	r.equal(a.Turn.ID, turnID)
	return a
}

// start runs whatever turn a thread has next, for a new owner.
func (r *rig) start(thread, owner string) (l model.Lease, turnID string) {
	r.Helper()
	l = r.claim(thread, owner)
	a := r.advance(l, full)
	if a == nil {
		r.Fatal("the thread has no turn to run")
	}
	return l, a.Turn.ID
}

// running is a new thread with one turn that runs under the lease.
func (r *rig) running(rt *turn.Runtime) (l model.Lease, turnID string) {
	r.Helper()
	th := r.thread()
	turnID = r.submit(th)
	l = r.claim(th, "r1")
	r.run(l, rt, turnID)
	return l, turnID
}

func (r *rig) begin(l model.Lease, turnID, key string, spec turn.Spec) turn.Outcome {
	r.Helper()
	out, err := r.turns.Begin(r.ctx, l, turnID, key, spec)
	r.ok(err)
	return out
}

func (r *rig) commit(l model.Lease, turnID, key, value string) {
	r.Helper()
	_, err := r.turns.Commit(r.ctx, l, turnID, key, json.RawMessage(value), nil, nil, nil, nil)
	r.ok(err)
}

func (r *rig) spawn(l model.Lease, turnID, key string) string {
	r.Helper()
	return r.spawned(r.begin(l, turnID, key, turn.Spec{Spawn: &turn.Spawn{Runtime: runtimeName}}))
}

// spawned is the thread id in a spawn's outcome.
func (r *rig) spawned(out turn.Outcome) string {
	r.Helper()
	if out.Done == nil {
		r.Fatalf("a spawn gave %+v; want its thread", out)
	}
	var v struct {
		Thread string `json:"thread_id"`
	}
	r.ok(json.Unmarshal(out.Done.Value, &v))
	if v.Thread == "" {
		r.Fatalf("a spawn gave %s; want a thread id", out.Done.Value)
	}
	return v.Thread
}

// finish runs a child's only turn to its end.
func (r *rig) finish(thread string, status model.TurnStatus, result, errMsg string) {
	r.Helper()
	l, id := r.start(thread, "child-runner")
	next, err := r.turns.End(r.ctx, l, id, status, json.RawMessage(result), errMsg)
	r.ok(err)
	if next != nil {
		r.Fatalf("the child has another turn: %+v", next)
	}
}

func (r *rig) events(thread string) []model.Event {
	r.Helper()
	evs, last, err := r.st.Events(r.ctx, thread, 0, 1000)
	r.ok(err)
	r.equal(int64(len(evs)), last)
	return evs
}

// log fails unless the thread's event types are exactly these.
func (r *rig) log(thread string, want ...string) []model.Event {
	r.Helper()
	evs := r.events(thread)
	got := []string{}
	for _, e := range evs {
		got = append(got, e.Type)
	}
	if !slices.Equal(got, want) {
		r.Fatalf("events %v; want %v", got, want)
	}
	return evs
}

type threadState struct{ Owned, Idle, Ready, Settle bool }

func (r *rig) state(thread string) threadState {
	r.Helper()
	var s threadState
	r.ok(r.pool.QueryRow(r.ctx, `SELECT owner IS NOT NULL, idle, coalesce(ready_at <= clock_timestamp(), false), settle
		FROM threads WHERE id = $1`, thread).Scan(&s.Owned, &s.Idle, &s.Ready, &s.Settle))
	return s
}

// free fails unless the thread has no owner and is ready or not, as given.
func (r *rig) free(thread string, ready bool) {
	r.Helper()
	if s := r.state(thread); s.Owned || s.Idle || s.Ready != ready {
		r.Fatalf("thread is %+v; want no owner and ready=%v", s, ready)
	}
}

// held fails unless the lease holds the thread idle, with nothing to do.
func (r *rig) held(l model.Lease) {
	r.Helper()
	states, err := r.turns.Renew(r.ctx, []model.Lease{l})
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: l.Thread}})
	r.equal(r.state(l.Thread), threadState{Owned: true, Idle: true})
}

// end ends a turn, after which the thread must have nothing else to run.
func (r *rig) end(l model.Lease, turnID string, status model.TurnStatus) {
	r.Helper()
	next, err := r.turns.End(r.ctx, l, turnID, status, nil, "")
	r.ok(err)
	if next != nil {
		r.Fatalf("the thread has another turn: %+v", next)
	}
}

// idle is a new thread that r1 holds with nothing to run, and its last turn.
func (r *rig) idle(rt *turn.Runtime) (l model.Lease, last string) {
	r.Helper()
	l, last = r.running(rt)
	r.end(l, last, model.TurnDone)
	return l, last
}

// expire lets a thread's lease run out.
func (r *rig) expire(thread string) {
	r.Helper()
	tag, err := r.pool.Exec(r.ctx, `UPDATE threads SET lease_until = clock_timestamp() - interval '1 second'
		WHERE id = $1 AND owner IS NOT NULL`, thread)
	r.ok(err)
	r.equal(tag.RowsAffected(), int64(1))
}

func (r *rig) next(l model.Lease, last string, rt *turn.Runtime) *turn.Assignment {
	r.Helper()
	a, err := r.turns.Next(r.ctx, l, last, *rt)
	r.ok(err)
	return a
}

type turnState struct {
	Status   model.TurnStatus
	Attempts int
	Error    string
	Cancel   bool
}

// cancelled is a turn that was cancelled before it ran.
var cancelled = turnState{Status: model.TurnCancelled, Error: "cancelled", Cancel: true}

func (r *rig) turnState(id string) turnState {
	r.Helper()
	var s turnState
	r.ok(r.pool.QueryRow(r.ctx, `SELECT status, attempts, error, cancel_requested FROM turns WHERE id = $1`, id).
		Scan(&s.Status, &s.Attempts, &s.Error, &s.Cancel))
	return s
}

// count runs a query that gives one number.
func (r *rig) count(sql string, args ...any) int {
	r.Helper()
	var n int
	r.ok(r.pool.QueryRow(r.ctx, sql, args...).Scan(&n))
	return n
}
