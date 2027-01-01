package postgres_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// trips records what goes to the server and is waited for: each statement, begin
// and commit included, and each batch as one. It leaves out that a connection
// prepares a statement once.
type trips struct {
	mu  sync.Mutex
	sql []string
}

func (r *trips) add(sql string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sql = append(r.sql, strings.Join(strings.Fields(sql), " "))
}

func (r *trips) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	sql := r.sql
	r.sql = nil
	return sql
}

func (r *trips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	r.add(d.SQL)
	return ctx
}
func (r *trips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *trips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	var all []string
	for _, q := range d.Batch.QueuedQueries {
		all = append(all, q.SQL)
	}
	r.add("batch: " + strings.Join(all, "; "))
	return ctx
}
func (r *trips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (r *trips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// How often each operation waits for the server when nobody else is there. A round
// trip costs most while a thread is locked. So a change may make a number here
// lower, and never higher.
//
// The operations of a runner are the calls that the engine's turn package makes in
// one transaction. Those are written out here, because this package is below it.
func TestRoundTrips(t *testing.T) {
	db := dbtest.Postgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ok(db.Migrate(ctx))
	cfg := db.Pool().Config()
	seen := &trips{}
	cfg.ConnConfig.Tracer = seen
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ok(err)
	t.Cleanup(pool.Close)
	st := postgres.New(pool)
	t.Cleanup(st.Close)

	count := func(what string, want int, do func() error) {
		t.Helper()
		seen.take()
		ok(do())
		if got := seen.take(); len(got) != want {
			t.Errorf("%s took %d round trips, want %d:\n\t%s", what, len(got), want, strings.Join(got, "\n\t"))
		}
	}
	thread := func() string {
		t.Helper()
		th, err := st.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r1"})
		ok(err)
		return th.ID
	}
	submission := store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}, MaxQueued: 100, Room: dbtest.Room(1000)}
	submit := func(thread string) string {
		t.Helper()
		sent, _, err := st.Submit(ctx, thread, submission)
		ok(err)
		return sent.Turn.ID
	}
	caps := model.Capabilities{Replay: true, Steer: true, Park: true}
	const ttl = time.Minute
	event := func(typ string) model.NewEvent { return model.NewEvent{Type: typ, Data: json.RawMessage(`{"n":1}`)} }
	claim := func(thread string) model.Lease {
		t.Helper()
		l, err := st.Claim(ctx, thread, "w1", ttl)
		ok(err)
		if l == nil {
			t.Fatalf("thread %s is not claimable", thread)
		}
		return *l
	}
	accept := func(l model.Lease) (turn string, err error) {
		return turn, st.FencedTree(ctx, l, func(f store.Fenced) error {
			if _, err := f.CancelledTurns(ctx); err != nil {
				return err
			}
			head, err := f.HeadTurn(ctx)
			if err != nil {
				return err
			}
			turn = head.ID
			if _, err := f.StartTurn(ctx, turn, "v1", caps); err != nil {
				return err
			}
			if _, err := f.Append(ctx, turn, "", event(model.EventTurnStarted)); err != nil {
				return err
			}
			if _, err := f.Refs(ctx); err != nil {
				return err
			}
			return f.Extend(ctx, ttl)
		})
	}
	begin := func(l model.Lease, s model.Step) error {
		return st.Fenced(ctx, l, func(f store.Fenced) error {
			if _, err := f.Turn(ctx, s.TurnID); err != nil {
				return err
			}
			if _, err := f.Step(ctx, s.TurnID, s.Key); err != nil {
				return err
			}
			return f.PutStep(ctx, s)
		})
	}

	free := thread()
	count("Submit on a free thread", 8, func() error { _, _, err := st.Submit(ctx, free, submission); return err })
	repeated := submission
	repeated.Key = "k"
	count("Submit with a key", 8, func() error { _, _, err := st.Submit(ctx, free, repeated); return err })
	count("a repeat of it", 2, func() error { _, _, err := st.Submit(ctx, free, repeated); return err })

	for _, tc := range []struct{ rows, want int }{{1, 6}, {16, 36}} {
		full := thread()
		ok(db.InTx(ctx, func(tx driver.Tx) error {
			for range tc.rows {
				if _, err := st.SubmitIn(ctx, tx, full, submission); err != nil {
					return err
				}
			}
			return nil
		}))
		what := "MoveInbox with one row"
		if tc.rows > 1 {
			what = "MoveInbox with 16 rows"
		}
		count(what, tc.want, func() error {
			moved, err := st.MoveInbox(ctx, full, store.MoveRows)
			if err == nil && len(moved) != tc.rows {
				t.Errorf("%d rows were moved, want %d", len(moved), tc.rows)
			}
			return err
		})
	}

	// The life of a turn.
	root := thread()
	submit(root)
	var l model.Lease
	var turn string
	count("Claim", 1, func() error { l = claim(root); return nil })
	count("Accept", 12, func() (err error) { turn, err = accept(l); return err })
	step := model.Step{TurnID: turn, Key: "s", Kind: model.KindStep, Effect: model.EffectPure, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
	count("BeginStep", 6, func() error { return begin(l, step) })
	count("Commit", 10, func() error {
		return st.Fenced(ctx, l, func(f store.Fenced) error {
			if _, err := f.Turn(ctx, turn); err != nil {
				return err
			}
			if _, err := f.Step(ctx, turn, "s"); err != nil {
				return err
			}
			step.State, step.Value = model.StepDone, json.RawMessage(`1`)
			if err := f.PutStep(ctx, step); err != nil {
				return err
			}
			if _, err := f.Append(ctx, turn, "s", event("a"), event("b")); err != nil {
				return err
			}
			if err := f.SaveRefs(ctx, map[string]string{"dir": "x"}); err != nil {
				return err
			}
			return f.Outbox(ctx, turn, []model.OutboxJob{{Queue: "mail"}, {Queue: "mail"}})
		})
	})
	var children []string
	spawn := func(key string) error {
		return st.Fenced(ctx, l, func(f store.Fenced) error {
			if _, err := f.Turn(ctx, turn); err != nil {
				return err
			}
			if _, err := f.Step(ctx, turn, key); err != nil {
				return err
			}
			if _, _, err := f.TreeSize(ctx); err != nil {
				return err
			}
			child, err := f.Spawn(ctx, store.NewChild{Turn: turn, Key: key, Runtime: "r1", Refs: map[string]string{"dir": "x"}})
			if err != nil {
				return err
			}
			children = append(children, child.ID)
			if err := f.PutStep(ctx, model.Step{TurnID: turn, Key: key, Kind: model.KindSpawn, State: model.StepDone, Attempts: 1,
				Epoch: l.Epoch, Value: json.RawMessage(`{"thread_id":"` + child.ID + `"}`)}); err != nil {
				return err
			}
			_, err = f.Append(ctx, turn, key, event(model.EventChildSpawned))
			return err
		})
	}
	count("Spawn", 11, func() error { return spawn("a") })
	ok(spawn("b"))
	ok(spawn("c"))

	ok(begin(l, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}))
	count("Answer", 7, func() error {
		refused, _, err := st.Answer(ctx, root, turn, "q", json.RawMessage(`1`))
		if refused != "" {
			t.Errorf("the answer was refused: %s", refused)
		}
		return err
	})

	end := func(l model.Lease, turn string) error {
		return st.FencedTree(ctx, l, func(f store.Fenced) error {
			if _, err := f.Turn(ctx, turn); err != nil {
				return err
			}
			if err := f.EndTurn(ctx, turn, model.TurnDone, json.RawMessage(`1`), ""); err != nil {
				return err
			}
			if _, err := f.Append(ctx, turn, "", event(model.EventTurnEnded)); err != nil {
				return err
			}
			if err := f.RequeueSteer(ctx, turn); err != nil {
				return err
			}
			if err := f.CancelChildren(ctx, turn); err != nil {
				return err
			}
			if err := f.NotifyParent(ctx, turn); err != nil {
				return err
			}
			if err := f.Outbox(ctx, turn, nil); err != nil {
				return err
			}
			if err := f.Extend(ctx, ttl); err != nil {
				return err
			}
			if _, err := f.CancelledTurns(ctx); err != nil {
				return err
			}
			if _, err := f.HeadTurn(ctx); err != nil {
				return err
			}
			return f.KeepIdle(ctx, false)
		})
	}
	cl := claim(children[0])
	childTurn, err := accept(cl)
	ok(err)
	count("End of a child's turn", 17, func() error { return end(cl, childTurn) })
	count("Cancel of a turn", 8, func() error { _, err := st.Cancel(ctx, model.CancelTarget{Turn: turn}); return err })
	count("Cancel of a thread", 5, func() error { _, err := st.Cancel(ctx, model.CancelTarget{Thread: root}); return err })
	count("Cancel of a tree", 6, func() error { _, err := st.Cancel(ctx, model.CancelTarget{Tree: root}); return err })
	count("Delete of a child", 12, func() error { return st.Delete(ctx, children[1], false) })
	count("End with a child", 14, func() error { return end(l, turn) })
	count("Delete of a tree", 9, func() error { return st.Delete(ctx, root, true) })

	alone := thread()
	submit(alone)
	l = claim(alone)
	turn, err = accept(l)
	ok(err)
	count("End without children", 11, func() error { return end(l, turn) })
}
