package turn_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/names"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

func effect(e model.Effect) model.StepSpec { return model.StepSpec{Effect: e} }

func ask(q string) model.StepSpec {
	return model.StepSpec{Ask: &model.Ask{Question: json.RawMessage(q)}}
}

func join(ids ...string) model.StepSpec { return model.StepSpec{Join: &model.Join{Threads: ids}} }

func TestBeginSameEpoch(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	for _, e := range []model.Effect{model.EffectPure, model.EffectIdempotent, model.EffectOnce} {
		for range 3 {
			r.equal(r.begin(l, id, fmt.Sprint("k", e), effect(e)), model.Outcome{Run: 1})
		}
	}
	r.log(l.Thread, model.EventTurnStarted)
	r.equal(r.count(`SELECT count(*) FROM steps WHERE state = 'begun' AND attempts = 1`), 3)
}

func TestBeginNewEpochRepeats(t *testing.T) {
	for name, e := range map[string]model.Effect{"pure": model.EffectPure, "idempotent": model.EffectIdempotent} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			l, id := r.running(full)
			r.begin(l, id, "k", effect(e))
			l = r.lose(l.Thread, "r2")
			r.run(l, full, id)
			r.equal(r.begin(l, id, "k", effect(e)), model.Outcome{Run: 2})
			// Asked again under the same lease: the same attempt, no event.
			r.equal(r.begin(l, id, "k", effect(e)), model.Outcome{Run: 2})
			evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnStarted, model.EventStepRetried)
			r.sameJSON(evs[2].Data, `{"attempt":2}`)
			r.equal(evs[2].StepKey, "k")
			r.equal(evs[2].TurnID, id)
		})
	}
}

func TestBeginNewEpochOnceIsUnknown(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "pay", effect(model.EffectOnce))
	l = r.lose(l.Thread, "r2")
	r.run(l, full, id)
	for range 2 {
		r.equal(r.begin(l, id, "pay", effect(model.EffectOnce)), model.Outcome{Unknown: true})
	}
	l = r.lose(l.Thread, "r3")
	r.run(l, full, id)
	r.equal(r.begin(l, id, "pay", effect(model.EffectOnce)), model.Outcome{Unknown: true})
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnStarted, model.EventStepUnknown, model.EventTurnStarted)
	r.equal(evs[2].StepKey, "pay")

	// Unknown is final: a late result doesn't replace it.
	r.commit(l, id, "pay", `1`)
	r.equal(r.begin(l, id, "pay", effect(model.EffectOnce)), model.Outcome{Unknown: true})
}

func TestBeginFinishedStep(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "good", effect(model.EffectOnce))
	r.commit(l, id, "good", `{"n":1}`)
	r.begin(l, id, "bad", effect(model.EffectPure))
	msg := "it broke"
	_, err := r.turns.Commit(r.ctx, l, id, "bad", nil, &msg, nil, nil, nil)
	r.ok(err)

	check := func() {
		t.Helper()
		out := r.begin(l, id, "good", effect(model.EffectOnce))
		if out.Done == nil || out.Done.State != model.StepDone {
			t.Fatalf("got %+v; want the stored value", out)
		}
		r.sameJSON(out.Done.Value, `{"n":1}`)
		out = r.begin(l, id, "bad", effect(model.EffectPure))
		if out.Done == nil || out.Done.State != model.StepFailed || out.Done.Error != msg {
			t.Fatalf("got %+v; want the stored failure", out)
		}
	}
	check()
	l = r.lose(l.Thread, "r2")
	r.run(l, full, id)
	check()
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnStarted)
}

func TestBeginRefusesAChangedStep(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	r.begin(l, id, "done", effect(model.EffectPure))
	r.commit(l, id, "done", `1`)
	for name, tc := range map[string]struct {
		key  string
		spec model.StepSpec
	}{
		"effect":                  {"k", effect(model.EffectOnce)},
		"kind ask":                {"k", ask(`"?"`)},
		"kind spawn":              {"k", model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName}}},
		"kind join":               {"k", join("x")},
		"kind of a finished step": {"done", ask(`"?"`)},
	} {
		if _, err := r.turns.Begin(r.ctx, l, id, tc.key, tc.spec, nil); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%s changed: got %v; want ErrInvalid", name, err)
		}
	}
	r.log(l.Thread, model.EventTurnStarted)
	r.equal(r.begin(l, id, "k", effect(model.EffectPure)), model.Outcome{Run: 1})
}

func TestBeginRefusesBadInput(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	for name, tc := range map[string]struct {
		key  string
		spec model.StepSpec
	}{
		"no key":                {"", effect(model.EffectPure)},
		"no effect":             {"k", model.StepSpec{}},
		"an unknown effect":     {"k", effect(model.EffectOnce + 1)},
		"a broken question":     {"k", ask(`{`)},
		"an empty question":     {"k", ask(``)},
		"a spawn of no runtime": {"k", model.StepSpec{Spawn: &model.Spawn{}}},
		"a spawn of both":       {"k", model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName, Bot: "b"}}},
		"a join of nothing":     {"k", join()},
		"a spawn with a ref over the limit": {"k", model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName,
			Refs: map[string]string{"r": string(make([]byte, model.MaxRefBytes+1))}}}},
	} {
		if _, err := r.turns.Begin(r.ctx, l, id, tc.key, tc.spec, nil); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%s: got %v; want ErrInvalid", name, err)
		}
	}
	r.equal(r.count(`SELECT count(*) FROM steps`), 0)
	r.equal(r.count(`SELECT count(*) FROM threads`), 1)
}

func TestBeginNeedsARunningTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	_, err := r.turns.Begin(r.ctx, l, second, "k", effect(model.EffectPure), nil) // queued
	r.is(err, model.ErrInvalid)
	next, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn, second)
	_, err = r.turns.Begin(r.ctx, l, second, "k", effect(model.EffectPure), nil) // offered
	r.is(err, model.ErrInvalid)
	r.accept(l, full, second)
	_, err = r.turns.Begin(r.ctx, l, first, "k", effect(model.EffectPure), nil) // ended
	r.is(err, model.ErrInvalid)

	// Parked, and claimed again but not started.
	r.begin(l, second, "q", ask(`"?"`))
	r.answer(l.Thread, second, "q", `1`)
	l = r.claim(l.Thread, "r2")
	_, err = r.turns.Begin(r.ctx, l, second, "q", ask(`"?"`), nil)
	r.is(err, model.ErrInvalid)

	_, other := r.running(full) // another thread's turn
	_, err = r.turns.Begin(r.ctx, l, other, "k", effect(model.EffectPure), nil)
	r.is(err, model.ErrNotFound)
}

// Every write of a runner that lost its thread is refused and leaves nothing.
func TestStaleLeaseStoresNothing(t *testing.T) {
	r := newRig(t)
	old, id := r.running(full)
	r.begin(old, id, "k", effect(model.EffectPure))
	l := r.lose(old.Thread, "r2")
	r.run(l, full, id)
	before := len(r.events(l.Thread))

	wrongOwner := l
	wrongOwner.Owner = old.Owner
	for _, stale := range []model.Lease{old, wrongOwner} {
		for key, spec := range map[string]model.StepSpec{
			"k": effect(model.EffectPure), "new": effect(model.EffectOnce), "ask": ask(`"?"`),
			"spawn": {Spawn: &model.Spawn{Runtime: runtimeName}}, "steer": {Steer: &model.Steer{}},
		} {
			_, err := r.turns.Begin(r.ctx, stale, id, key, spec, nil)
			r.is(err, model.ErrLeaseLost)
		}
		_, err := r.turns.Commit(r.ctx, stale, id, "k", json.RawMessage(`1`), nil,
			[]model.NewEvent{{Type: "x"}}, map[string]string{"a": "b"}, []model.OutboxJob{{Queue: "q", Kind: "k"}})
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.Text(r.ctx, stale, id, "k", 0, "late")
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.SaveRefs(r.ctx, stale, map[string]string{"a": "b"}, false, "")
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.End(r.ctx, stale, id, model.TurnDone, nil, "", nil)
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.SaveRefs(r.ctx, stale, map[string]string{"a": "b"}, true, "")
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.Next(r.ctx, stale, *full)
		r.is(err, model.ErrLeaseLost)
		_, err = r.turns.Offer(r.ctx, stale, full)
		r.is(err, model.ErrLeaseLost)
		_, _, err = r.turns.Accept(r.ctx, stale, id, *full)
		r.is(err, model.ErrLeaseLost)
	}
	r.equal(len(r.events(l.Thread)), before)
	r.equal(r.count(`SELECT (SELECT count(*) FROM refs) + (SELECT count(*) FROM outbox)`), 0)
	r.equal(r.count(`SELECT count(*) FROM steps`), 1)
	r.equal(r.count(`SELECT count(*) FROM steps WHERE state = 'begun' AND attempts = 1`), 1)
	r.equal(r.count(`SELECT count(*) FROM threads`), 1)
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.equal(r.state(l.Thread).Owned, true)
}

func TestAskParks(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	spec := ask(`{"text":"go on?"}`)
	r.equal(r.begin(l, id, "q", spec), model.Outcome{Parked: true})
	r.free(l.Thread, false)
	r.equal(r.turnState(id).Status, model.TurnParked)
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked)
	r.sameJSON(evs[1].Data, `{"key":"q","question":{"text":"go on?"}}`)
	r.sameJSON(evs[2].Data, `{"on":"ask","key":"q"}`)

	r.answer(l.Thread, id, "q", `{"yes":true}`)
	r.free(l.Thread, true)

	l = r.claim(l.Thread, "r2")
	r.equal(r.run(l, full, id).Attempt, 1) // waiting is not a lost runner
	for range 2 {
		out := r.begin(l, id, "q", spec)
		if out.Done == nil || out.Done.State != model.StepDone {
			t.Fatalf("got %+v; want the answer", out)
		}
		r.sameJSON(out.Done.Value, `{"yes":true}`)
	}
	evs = r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked,
		model.EventTurnStarted, model.EventAnswer)
	r.sameJSON(evs[4].Data, `{"key":"q","answer":{"yes":true}}`)
}

// A turn woken before the answer is there parks again and doesn't repeat
// its question.
func TestAskParksAgainWithoutAnswer(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	child := r.spawn(l, id, "c")
	r.begin(l, id, "q", ask(`"?"`))
	r.submit(l.Thread)
	r.finish(child, model.TurnDone, `1`, "") // the turn may be waiting for this
	l = r.claim(l.Thread, "r2")
	r.run(l, full, id) // the parked turn comes before the queued one
	r.equal(r.begin(l, id, "q", ask(`"?"`)), model.Outcome{Parked: true})
	r.free(l.Thread, false)
	r.log(l.Thread, model.EventTurnStarted, model.EventChildSpawned, model.EventQuestion, model.EventTurnParked,
		model.EventTurnStarted, model.EventTurnParked)
}

// What doesn't concern a parked turn leaves it alone, and nothing of it is in
// the log.
func TestParkedTurnSleepsOn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "q", ask(`"?"`))
	quiet := []string{model.EventTurnStarted, model.EventQuestion, model.EventTurnParked}
	first, second := r.submit(l.Thread), r.submit(l.Thread)
	r.free(l.Thread, false)
	for _, rt := range []*model.RuntimeInfo{full, nil} { // with a runner, and as the engine alone
		r.cancel(first)
		r.settle(r.claim(l.Thread, "r2"), rt)
		r.free(l.Thread, false)
		quiet = append(quiet, model.EventTurnEnded)
		r.log(l.Thread, quiet...)
		first = second
	}

	// An answer that comes together with a cancel isn't lost.
	first = r.submit(l.Thread)
	r.cancel(first)
	r.answer(l.Thread, id, "q", `1`)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.free(l.Thread, true)
	r.run(r.claim(l.Thread, "r2"), full, id)
	r.log(l.Thread, append(quiet, model.EventTurnEnded, model.EventTurnStarted)...)
}

func TestAskWaitsWhenTheRuntimeCannotPark(t *testing.T) {
	r := newRig(t)
	l, id := r.running(&model.RuntimeInfo{Version: "v1"})
	for range 2 {
		r.equal(r.begin(l, id, "q", ask(`"?"`)), model.Outcome{Wait: waitRetry})
	}
	r.equal(r.state(l.Thread).Owned, true)
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion)

	r.answer(l.Thread, id, "q", `42`)
	out := r.begin(l, id, "q", ask(`"?"`)) // under the same lease
	if out.Done == nil {
		t.Fatalf("got %+v; want the answer", out)
	}
	r.sameJSON(out.Done.Value, `42`)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventAnswer)
}

func TestCancelBeforeParkEndsTheTurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.cancel(id)
	r.equal(r.begin(l, id, "q", ask(`"?"`)), model.Outcome{Parked: true})
	r.free(l.Thread, true)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.equal(r.turnState(id).Status, model.TurnCancelled)
	r.free(l.Thread, false)
}

func TestSpawn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	input := []model.Message{{Role: "user", Text: "sub"}}
	spec := model.StepSpec{Spawn: &model.Spawn{Runtime: "helper", Input: input, Refs: map[string]string{"doc": "d1"}}}
	child := r.spawned(r.begin(l, id, "s", spec))
	r.free(child, true)
	r.equal(r.count(`SELECT count(*) FROM turns WHERE thread_id = $1 AND status = 'queued'`, child), 1)
	r.equal(r.count(`SELECT count(*) FROM threads WHERE id = $1 AND parent_id = $2 AND runtime = 'helper'`, child, l.Thread), 1)

	r.equal(r.spawned(r.begin(l, id, "s", spec)), child)
	l = r.lose(l.Thread, "r2")
	r.run(l, full, id)
	r.equal(r.spawned(r.begin(l, id, "s", spec)), child)
	r.equal(r.count(`SELECT count(*) FROM threads`), 2)

	evs := r.log(l.Thread, model.EventTurnStarted, model.EventChildSpawned, model.EventTurnStarted)
	r.sameJSON(evs[1].Data, fmt.Sprintf(`{"key":"s","thread_id":%q}`, child))
	r.log(child)
	a := r.advance(r.claim(child, "c"), full)
	r.equal(a.Turn.Input, input)
	r.equal(a.Refs["doc"].Value, "d1")
}

// The first span of a child's turn says whose it is. The identifiers are read from the
// database, which needs a connection, so nobody may ask for them while the spawn has its
// transaction open: with a pool of one connection, they couldn't be read then.
func TestSpanOfAChildWithOneConnection(t *testing.T) {
	t.Parallel()
	db := dbtest.Postgres(t)
	r := rigOn(t, db, db.Store, turn.Options{})
	r.ok(db.Migrate(r.ctx))
	l, id := r.running(full)

	cfg := db.Pool().Config()
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = 1, 0, 0
	pool, err := pgxpool.NewWithConfig(r.ctx, cfg)
	r.ok(err)
	t.Cleanup(pool.Close)
	st := postgres.New(pool)
	t.Cleanup(st.Close)
	spans := tracetest.NewSpanRecorder()
	// Nothing was asked for yet, neither the tenant nor the runtime.
	tracer := telemetry.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)), 0, names.New(st, slog.Default()))
	r.turns = rigOn(t, db, st, turn.Options{Tracer: tracer}).turns

	child := r.spawned(r.begin(l, id, "k", model.StepSpec{Spawn: &model.Spawn{Runtime: "helper"}}))
	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("there are %d spans; want that of the child's submit", len(ended))
	}
	got := map[string]string{}
	for _, kv := range ended[0].Attributes() {
		got[string(kv.Key)] = kv.Value.Emit()
	}
	r.equal(got, map[string]string{"botcore.origin": telemetry.OriginChild, "botcore.thread.id": child,
		"botcore.tenant.id": db.NameID(t, model.NameTenant, "acme"), "botcore.runtime.id": db.NameID(t, model.NameRuntime, "helper")})
}

func TestSpawnLimits(t *testing.T) {
	refuse := func(r *rig, l model.Lease, id, key string) {
		r.Helper()
		stored := func() []int {
			return []int{r.count(`SELECT count(*) FROM threads`), r.count(`SELECT count(*) FROM turns`),
				r.count(`SELECT count(*) FROM steps`), r.count(`SELECT count(*) FROM events`)}
		}
		before := stored()
		before[2]++ // the refusal is the outcome of a step
		_, err := r.turns.Begin(r.ctx, l, id, key, model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName}}, nil)
		r.is(err, model.ErrLimit)
		r.equal(stored(), before)
	}
	t.Run("depth", func(t *testing.T) {
		r := newRigWith(t, model.TreeLimits{Depth: 2, Children: 9, Threads: 9})
		l, id := r.running(full)
		cl, cid := r.start(r.spawn(l, id, "a"), "c")
		refuse(r, cl, cid, "b")
	})
	t.Run("children", func(t *testing.T) {
		r := newRigWith(t, model.TreeLimits{Depth: 9, Children: 2, Threads: 9})
		l, id := r.running(full)
		first := r.spawn(l, id, "a")
		r.spawn(l, id, "b")
		refuse(r, l, id, "c")
		r.equal(r.spawn(l, id, "a"), first) // a repeat is not a new child
	})
	t.Run("threads", func(t *testing.T) {
		r := newRigWith(t, model.TreeLimits{Depth: 9, Children: 9, Threads: 3})
		l, id := r.running(full)
		cl, cid := r.start(r.spawn(l, id, "a"), "c")
		r.spawn(cl, cid, "b")
		refuse(r, cl, cid, "c")
		refuse(r, l, id, "c")
	})
}

// The limits are on what is unfinished. So a turn can start one child after
// another without end, and is refused one too many at once.
func TestSpawnsForever(t *testing.T) {
	r := newRigWith(t, model.TreeLimits{Depth: 9, Children: 2, Threads: 3})
	l, id := r.running(full)
	for i := range 10 {
		r.finish(r.spawn(l, id, fmt.Sprint(i)), model.TurnDone, "", "")
	}
	r.spawn(l, id, "one")
	last := r.spawn(l, id, "two")
	spawn := model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName}}
	if _, err := r.turns.Begin(r.ctx, l, id, "three", spawn, nil); !errors.Is(err, model.ErrLimit) || !strings.Contains(err.Error(), "unfinished") {
		t.Fatalf("a third child at once: %v; want it refused because of those that are unfinished", err)
	}
	r.finish(last, model.TurnFailed, "", "no luck")
	r.spawn(l, id, "four")
}

// A refused spawn is a stored outcome like any other. A rerun gets the same one,
// however many children have finished meanwhile, or it would do other things than
// the first run. Only a new step asks again.
func TestRefusedSpawnStaysRefused(t *testing.T) {
	r := newRigWith(t, model.TreeLimits{Depth: 9, Children: 1, Threads: 9})
	l, id := r.running(full)
	child := r.spawn(l, id, "one")
	refused := func(l model.Lease) string {
		t.Helper()
		_, err := r.turns.Begin(r.ctx, l, id, "two", model.StepSpec{Spawn: &model.Spawn{Runtime: runtimeName}}, nil)
		r.is(err, model.ErrLimit)
		return err.Error()
	}
	first := refused(l)
	r.equal(r.begin(l, id, "j", join(child)).Parked, true)
	r.finish(child, model.TurnDone, "", "")

	l = r.claim(l.Thread, "r2")
	r.run(l, full, id)
	r.equal(r.spawn(l, id, "one"), child)
	r.equal(refused(l), first)
	r.equal(refused(l), first) // its answer was lost
	r.equal(r.begin(l, id, "j", join(child)).Done != nil, true)
	r.equal(r.count(`SELECT count(*) FROM threads`), 2)
	r.spawn(l, id, "three")
	// The key belongs to a spawn, as after any other.
	_, err := r.turns.Begin(r.ctx, l, id, "two", effect(model.EffectPure), nil)
	r.is(err, model.ErrInvalid)
}

func TestJoin(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	good, bad, gone := r.spawn(l, id, "a"), r.spawn(l, id, "b"), r.spawn(l, id, "c")
	spec := join(good, bad, gone)
	r.equal(r.begin(l, id, "j", spec), model.Outcome{Parked: true})
	r.free(l.Thread, false)
	evs := r.events(l.Thread)
	r.equal(evs[len(evs)-1].Type, model.EventTurnParked)
	r.sameJSON(evs[len(evs)-1].Data, `{"on":"join","key":"j"}`)

	// One child ends: the parent looks and parks again.
	r.finish(good, model.TurnDone, `{"n":1}`, "")
	r.free(l.Thread, true)
	l = r.claim(l.Thread, "r2")
	r.run(l, full, id)
	r.equal(r.begin(l, id, "j", spec), model.Outcome{Parked: true})
	r.free(l.Thread, false)

	r.finish(bad, model.TurnFailed, "", "it broke")
	r.finish(gone, model.TurnCancelled, "", "stopped")
	r.free(l.Thread, true)
	l = r.claim(l.Thread, "r3")
	r.run(l, full, id)
	want := fmt.Sprintf(`[{"thread_id":%q,"status":"done","result":{"n":1}},
		{"thread_id":%q,"status":"failed","error":"it broke"},
		{"thread_id":%q,"status":"cancelled","error":"stopped"}]`, good, bad, gone)
	for range 2 {
		out := r.begin(l, id, "j", spec)
		if out.Done == nil {
			t.Fatalf("got %+v; want the results", out)
		}
		r.sameJSON(out.Done.Value, want)
	}
	evs = r.events(l.Thread)
	r.equal(evs[len(evs)-1].Type, model.EventChildrenJoined)
	r.sameJSON(evs[len(evs)-1].Data, `{"results":`+want+`}`)
}

func TestJoinOfEndedChildrenDoesNotPark(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	child := r.spawn(l, id, "a")
	r.finish(child, model.TurnDone, `1`, "")
	if out := r.begin(l, id, "j", join(child)); out.Done == nil {
		t.Fatalf("got %+v; want the results", out)
	}
	r.equal(r.state(l.Thread).Owned, true)
}

func TestJoinIsRefusedWhenTheRuntimeCannotPark(t *testing.T) {
	r := newRig(t)
	l, id := r.running(&model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Replay: true}})
	child := r.spawn(l, id, "a")
	r.finish(child, model.TurnDone, `1`, "")
	_, err := r.turns.Begin(r.ctx, l, id, "j", join(child), nil) // even with nothing to wait for
	r.is(err, model.ErrInvalid)
	var fix *model.FixError
	if !errors.As(err, &fix) || fix.Fix == "" {
		t.Fatalf("got %v; want a fix with it", err)
	}
	r.equal(r.count(`SELECT count(*) FROM steps WHERE kind = 'join'`), 0)
	r.equal(r.turnState(id).Status, model.TurnRunning)
}

func TestJoinRefusesOtherThreads(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	child := r.spawn(l, id, "a")
	for _, other := range []string{r.thread(), l.Thread, "not-an-id"} {
		_, err := r.turns.Begin(r.ctx, l, id, "j", join(child, other), nil)
		r.is(err, model.ErrInvalid)
	}
	r.equal(r.count(`SELECT count(*) FROM steps WHERE kind = 'join'`), 0)
	r.equal(r.state(l.Thread).Owned, true)
}
