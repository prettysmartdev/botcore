package turn_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

func TestNewChecksOptions(t *testing.T) {
	for name, change := range map[string]func(*turn.Options){
		"nothing":               func(o *turn.Options) { *o = turn.Options{} },
		"no lease":              func(o *turn.Options) { o.LeaseTTL = 0 },
		"a negative lease":      func(o *turn.Options) { o.LeaseTTL = -1 },
		"no attempts":           func(o *turn.Options) { o.MaxAttempts = 0 },
		"no wait":               func(o *turn.Options) { o.WaitRetry = 0 },
		"no limit for question": func(o *turn.Options) { o.AskLimit = 0 },
		"no logger":             func(o *turn.Options) { o.Logger = nil },
	} {
		o := testOptions(turn.Options{})
		change(&o)
		if _, err := turn.New(nil, o); err == nil {
			t.Errorf("New accepted options with %s", name)
		}
	}
}

func TestCommitStoresEverythingOnce(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	commit := func(value string) int64 {
		t.Helper()
		last, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(value), nil,
			[]model.NewEvent{{Type: "message", ID: "m1", Data: json.RawMessage(`{"a":1}`)}, {Type: "note"}},
			map[string]string{"snap": "s1"},
			[]model.OutboxJob{{Queue: "mail", Kind: "send", Data: json.RawMessage(`{"to":"x"}`)}})
		r.ok(err)
		return last
	}
	r.equal(commit(`"first"`), int64(3))
	r.equal(commit(`"second"`), int64(3)) // the repeat stores nothing

	evs := r.log(l.Thread, model.EventTurnStarted, "message", "note")
	r.equal(evs[1].ID, "m1")
	r.equal(evs[1].StepKey, "k")
	r.equal(evs[1].TurnID, id)
	r.sameJSON(evs[1].Data, `{"a":1}`)
	r.equal(r.count(`SELECT count(*) FROM outbox`), 1)
	r.equal(r.count(`SELECT count(*) FROM outbox WHERE turn_id = $1 AND queue = 'mail' AND kind = 'send'`, id), 1)
	// The ref's position is after the step's events.
	r.equal(r.count(`SELECT count(*) FROM refs WHERE key = 'snap' AND value = 's1' AND seq = 3`), 1)
	r.sameJSON(r.begin(l, id, "k", effect(model.EffectPure)).Done.Value, `"first"`)
}

// A turn that ends stores its jobs, whatever its status, and a repeat adds
// none.
func TestEndStoresJobsOnce(t *testing.T) {
	for _, status := range []model.TurnStatus{model.TurnDone, model.TurnFailed} {
		t.Run(string(status), func(t *testing.T) {
			r := newRig(t)
			l, id := r.running(full)
			jobs := []model.OutboxJob{{Queue: "mail", Kind: "send", Data: json.RawMessage(`{"to":"x"}`)}, {Queue: "log"}}
			for range 2 {
				_, err := r.turns.End(r.ctx, l, id, status, nil, "", jobs)
				r.ok(err)
			}
			r.equal(r.count(`SELECT count(*) FROM outbox WHERE turn_id = $1`, id), 2)
		})
	}
}

func TestJobsAreChecked(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	for _, bad := range []model.OutboxJob{{}, {Kind: "k"}, {Queue: "q", Data: json.RawMessage(`{`)}} {
		jobs := []model.OutboxJob{{Queue: "q"}, bad}
		_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, nil, nil, jobs)
		r.is(err, model.ErrInvalid)
		_, err = r.turns.End(r.ctx, l, id, model.TurnDone, nil, "", jobs)
		r.is(err, model.ErrInvalid)
	}
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.equal(r.count(`SELECT count(*) FROM outbox`), 0)
}

func TestCommitIsAllOrNothing(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "x"}},
		map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}, nil)
	r.is(err, model.ErrInvalid)
	r.log(l.Thread, model.EventTurnStarted)
	r.equal(r.begin(l, id, "k", effect(model.EffectPure)), model.Outcome{Run: 1})
}

func TestCommitRefusesBadInput(t *testing.T) {
	r := newRig(t)
	l, id := r.running(&model.RuntimeInfo{Version: "v1"})
	r.begin(l, id, "k", effect(model.EffectPure))
	r.begin(l, id, "q", ask(`"?"`))
	refuse := func(what, key, value string, events ...model.NewEvent) {
		t.Helper()
		if _, err := r.turns.Commit(r.ctx, l, id, key, json.RawMessage(value), nil, events, nil, nil); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%s: got %v; want ErrInvalid", what, err)
		}
	}
	for _, typ := range []string{"", "turn.started", "turn.mine", "step.text", "step.x", "child.spawned", "child.x", "question", "question.x", "answer"} {
		refuse("event type "+typ, "k", `1`, model.NewEvent{Type: "fine"}, model.NewEvent{Type: typ})
	}
	refuse("event data", "k", `1`, model.NewEvent{Type: "x", Data: json.RawMessage(`{`)})
	refuse("no value", "k", ``)
	refuse("broken value", "k", `{`)
	refuse("a step that never began", "never", `1`)
	refuse("a value for a question", "q", `"my own answer"`)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion)
	r.equal(r.begin(l, id, "k", effect(model.EffectPure)), model.Outcome{Run: 1})

	// Names that only look like botcore's own are the runtime's.
	_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "turning"}, {Type: "questions"}}, nil, nil)
	r.ok(err)
}

// The thread moved on to its next turn under the same lease. A late write
// for the turn before it must not land after that turn's turn.ended.
func TestLateWritesToAnEndedTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	r.begin(l, first, "open", effect(model.EffectPure))
	r.begin(l, first, "finished", effect(model.EffectPure))
	r.commit(l, first, "finished", `1`)
	next, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn, second)
	r.accept(l, full, second)

	_, err = r.turns.Commit(r.ctx, l, first, "open", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "x"}}, nil, nil)
	r.is(err, model.ErrInvalid)
	_, err = r.turns.Text(r.ctx, l, first, "open", 0, "late")
	r.is(err, model.ErrInvalid)
	r.commit(l, first, "finished", `1`) // a repeat is still a no-op
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnStarted)
}

func TestText(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	_, err := r.turns.Text(r.ctx, l, id, "k", 0, "early") // not begun
	r.is(err, model.ErrInvalid)
	r.begin(l, id, "k", effect(model.EffectPure))
	last, err := r.turns.Text(r.ctx, l, id, "k", 0, "héllo")
	r.ok(err)
	r.equal(last, int64(2))
	last, err = r.turns.Text(r.ctx, l, id, "k", 6, " you")
	r.ok(err)
	r.equal(last, int64(3))
	// A repeat stores nothing, and one that overlaps stores what is new.
	last, err = r.turns.Text(r.ctx, l, id, "k", 0, "héllo")
	r.ok(err)
	r.equal(last, int64(3))
	last, err = r.turns.Text(r.ctx, l, id, "k", 6, " you there")
	r.ok(err)
	r.equal(last, int64(4))
	for _, offset := range []int64{-1, 17} { // a gap
		_, err = r.turns.Text(r.ctx, l, id, "k", offset, "x")
		r.is(err, model.ErrInvalid)
	}
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventStepText, model.EventStepText, model.EventStepText)
	r.sameJSON(evs[1].Data, `{"attempt":1,"offset":0,"text":"héllo"}`)
	r.sameJSON(evs[2].Data, `{"attempt":1,"offset":6,"text":" you"}`)
	r.sameJSON(evs[3].Data, `{"attempt":1,"offset":10,"text":" there"}`)
	r.equal(evs[1].StepKey, "k")

	// The runner runs the step again: its text starts over, and says so.
	again := effect(model.EffectPure)
	again.Rerun = true
	r.equal(r.begin(l, id, "k", again), model.Outcome{Run: 2})
	_, err = r.turns.Text(r.ctx, l, id, "k", 0, "hi")
	r.ok(err)
	evs = r.log(l.Thread, model.EventTurnStarted, model.EventStepText, model.EventStepText, model.EventStepText,
		model.EventStepRetried, model.EventStepText)
	r.sameJSON(evs[4].Data, `{"attempt":2}`)
	r.sameJSON(evs[5].Data, `{"attempt":2,"offset":0,"text":"hi"}`)

	_, other := r.running(full)
	_, err = r.turns.Text(r.ctx, l, other, "k", 0, "x")
	r.is(err, model.ErrNotFound)
}

func TestEarlyText(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	_, _, err := r.turns.Early(r.ctx, l, id, "k", 0, "x") // not begun
	r.is(err, model.ErrInvalid)
	r.begin(l, id, "k", effect(model.EffectPure))
	before := len(r.events(l.Thread))
	// Another instance, which hears of nothing that this one does.
	other, err := turn.New(r.db.Store, testOptions(turn.Options{}))
	r.ok(err)
	defer other.Close()
	instances := []*turn.Turns{r.turns, other}
	early := func(offset int64, attempt int) {
		t.Helper()
		for _, turns := range instances {
			text, of, err := turns.Early(r.ctx, l, id, "k", offset, "x")
			r.ok(err)
			r.equal(text, model.EarlyText{Thread: l.Thread, Turn: id, Step: "k", Attempt: attempt, Offset: offset, Text: "x"})
			r.equal(of.Scope.Path(), "acme/")
			r.equal(of.Root, l.Thread)
		}
	}
	for i := range int64(3) {
		early(i, 1)
	}
	r.equal(len(r.events(l.Thread)), before)

	// Every piece after a new run has its attempt, also one that follows the last
	// piece of the run before.
	again := effect(model.EffectPure)
	again.Rerun = true
	r.begin(l, id, "k", again)
	early(3, 2)
	early(20, 2) // the ones between went to another instance

	// The very next piece after the thread was taken over is refused, although it
	// follows one that was let through a moment ago.
	taken := r.lose(l.Thread, "r2")
	for _, turns := range instances {
		_, _, err = turns.Early(r.ctx, l, id, "k", 21, "x")
		r.is(err, model.ErrLeaseLost)
	}
	r.run(taken, full, id)
	r.begin(taken, id, "k", effect(model.EffectPure))
	_, _, err = r.turns.Early(r.ctx, l, id, "k", 22, "x")
	r.is(err, model.ErrLeaseLost)
	l = taken
	early(0, 3)
	r.commit(l, id, "k", "1")
	_, _, err = r.turns.Early(r.ctx, l, id, "k", 1, "x")
	r.is(err, model.ErrInvalid)
}

// gated is a store whose TextSteps waits, or fails.
type gated struct {
	store.Store
	asked chan int      // how many keys
	pass  chan struct{} // for each query
	mu    sync.Mutex
	err   error
}

func (g *gated) TextSteps(ctx context.Context, keys []store.TextKey) ([]store.TextState, error) {
	g.asked <- len(keys)
	<-g.pass
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		return nil, g.err
	}
	return g.Store.TextSteps(ctx, keys)
}

// While a query runs, all pieces that come wait for one more, which begins after
// they came.
func TestEarlyTextInBatches(t *testing.T) {
	r := newRig(t)
	g := &gated{Store: r.st, asked: make(chan int, 100), pass: make(chan struct{}, 100)}
	turns, err := turn.New(g, testOptions(turn.Options{}))
	r.ok(err)
	defer turns.Close()
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	stale := l
	stale.Epoch--
	const many = 50
	answers := make(chan error, 2*many)
	piece := func(ctx context.Context, l model.Lease) {
		_, _, err := turns.Early(ctx, l, id, "k", 0, "x")
		answers <- err
	}
	go piece(r.ctx, l)
	r.equal(<-g.asked, 1)
	for i := range many {
		if i%2 == 0 {
			go piece(r.ctx, l)
		} else {
			go piece(r.ctx, stale)
		}
	}
	gone, cancel := context.WithCancel(r.ctx)
	cancel()
	piece(gone, l) // it waits no longer than its caller
	r.is(<-answers, context.Canceled)
	await.Until(t, "all pieces to wait", func() bool { return turns.EarlyWaiting() >= many })
	g.pass <- struct{}{}
	r.ok(<-answers)
	r.equal(<-g.asked, many) // without the one that nobody waits for
	g.pass <- struct{}{}
	good, lost := 0, 0
	for range many {
		if err := <-answers; err == nil {
			good++
		} else {
			r.is(err, model.ErrLeaseLost)
			lost++
		}
	}
	r.equal([]int{good, lost}, []int{many / 2, many / 2})
	r.equal(len(g.asked), 0)

	// If the store can't say, the piece doesn't pass, and the next one is asked
	// about again.
	g.mu.Lock()
	g.err = model.ErrUnavailable
	g.mu.Unlock()
	g.pass <- struct{}{}
	piece(r.ctx, l)
	r.is(<-answers, model.ErrUnavailable)
	g.mu.Lock()
	g.err = nil
	g.mu.Unlock()
	g.pass <- struct{}{}
	piece(r.ctx, l)
	r.ok(<-answers)
}

// The database answers, but slowly, and more steps write than one query takes. Then
// pieces are lost, but some always get through, and nothing piles up.
func TestEarlyTextWithASlowDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		most := 0
		check, waiting := turn.EarlyChecks(func(_ context.Context, keys []store.TextKey) ([]store.TextState, error) {
			most = max(most, len(keys))
			time.Sleep(200 * time.Millisecond)
			return make([]store.TextState, len(keys)), nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		var passed atomic.Int64
		var wg sync.WaitGroup
		for i := range 3 * turn.MostWaiting {
			wg.Go(func() {
				time.Sleep(time.Duration(i) * 30 * time.Microsecond)
				for ctx.Err() == nil { // as the SDKs do it
					one, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
					if _, err := check(one, store.TextKey{Step: strconv.Itoa(i)}); err == nil {
						passed.Add(1)
					} else if !errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
						t.Errorf("a piece that is lost: %v", err)
					}
					cancel()
					time.Sleep(100 * time.Millisecond)
				}
			})
		}
		for second := range 10 {
			time.Sleep(time.Second)
			if n := passed.Swap(0); n < turn.MostWaiting {
				t.Errorf("second %d: only %d pieces passed", second, n)
			}
			if n := waiting(); n > turn.MostWaiting {
				t.Errorf("second %d: %d pieces wait", second, n)
			}
		}
		cancel()
		wg.Wait()
		time.Sleep(time.Second) // the last query ends
		if most > turn.MostWaiting {
			t.Errorf("a query for %d pieces", most)
		}
		if n := waiting(); n != 0 {
			t.Errorf("%d pieces wait, and nobody for them", n)
		}
	})
}

func TestSaveRefs(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	last, err := r.turns.SaveRefs(r.ctx, l, map[string]string{"a": "1", "b": "2"}, false, "")
	r.ok(err)
	r.equal(last, int64(1))
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"a": "3"}, false, "")
	r.ok(err)
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"c": "ok", "big": strings.Repeat("x", model.MaxRefBytes+1)}, false, "")
	r.is(err, model.ErrInvalid)

	l = r.lose(l.Thread, "r2")
	r.equal(r.run(l, full, id).Refs, map[string]model.Ref{"a": {Value: "3", Seq: 1}, "b": {Value: "2", Seq: 1}})
}

func TestOldestTurnIsFirst(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first := r.submit(th)
	r.submit(th)
	l := r.claim(th, "r1")
	a := r.run(l, full, first)
	r.equal(a.Attempt, 1)
	r.equal(a.Lease, l)
	r.equal(a.TTL, time.Minute)
	r.equal(a.Thread.LastSeq, int64(1))
	r.equal(a.Turn.Input, []model.Message{{Role: "user", Text: "hi"}})
	evs := r.log(th, model.EventTurnStarted)
	r.sameJSON(evs[0].Data, `{"attempt":1,"input":[{"role":"user","text":"hi"}]}`)
	r.equal(evs[0].TurnID, first)
	r.equal(r.turnState(first).Status, model.TurnRunning)
}

func TestOfferWithNothingToDo(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	r.db.Exec(r, `UPDATE threads SET ready_at = created_at WHERE id = $1`, th)
	r.settle(r.claim(th, "r1"), full)
	r.free(th, false)
	r.log(th)
}

func TestAttemptLimit(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	for n := 2; n <= maxAttempts; n++ {
		l = r.lose(l.Thread, "r")
		r.equal(r.run(l, full, first).Attempt, n)
	}
	l = r.lose(l.Thread, "r")
	r.equal(r.run(l, full, second).Attempt, 1)
	s := r.turnState(first)
	if s.Status != model.TurnFailed || s.Attempts != maxAttempts || s.Error == "" {
		t.Fatalf("the turn at its limit is %+v; want failed with an error", s)
	}
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnStarted, model.EventTurnStarted,
		model.EventTurnEnded, model.EventTurnStarted)
	r.equal(evs[3].TurnID, first)
	var data map[string]string
	r.ok(json.Unmarshal(evs[3].Data, &data))
	r.equal(data, map[string]string{"status": "failed", "error": s.Error})
}

func TestAttemptLimitWithoutARunner(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	for range maxAttempts - 1 {
		l = r.lose(l.Thread, "r")
		r.run(l, full, first)
	}
	r.settle(r.lose(l.Thread, "engine"), nil)
	r.equal(r.turnState(first).Status, model.TurnFailed)
	r.equal(r.turnState(second).Status, model.TurnQueued)
	r.free(l.Thread, true)
}

func TestLostRunnerWithoutReplay(t *testing.T) {
	r := newRig(t)
	rt := &model.RuntimeInfo{Version: "v1", Caps: model.Capabilities{Park: true}}
	l, first := r.running(rt)
	second := r.submit(l.Thread)
	l = r.lose(l.Thread, "r2")
	r.run(l, rt, second)
	r.equal(r.turnState(first).Status, model.TurnFailed)

	// A parked turn did not lose its runner, so it goes on.
	r.begin(l, second, "q", ask(`"?"`))
	r.answer(l.Thread, second, "q", `1`)
	r.run(r.claim(l.Thread, "r3"), rt, second)
}

func TestVersionMismatch(t *testing.T) {
	r := newRig(t)
	v2 := &model.RuntimeInfo{Version: "v2", Caps: full.Caps}
	l, id := r.running(full)
	r.settle(r.lose(l.Thread, "r2"), v2)
	r.free(l.Thread, true)
	r.equal(r.turnState(id), turnState{Status: model.TurnRunning, Attempts: 1})
	r.log(l.Thread, model.EventTurnStarted)

	r.equal(r.run(r.claim(l.Thread, "r3"), full, id).Attempt, 2)
}

func TestOfferWithoutARuntime(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first, second, third := r.submit(th), r.submit(th), r.submit(th)
	r.cancel(first)
	r.cancel(second)
	r.settle(r.claim(th, "engine"), nil)
	r.equal(r.turnState(first), cancelled)
	r.equal(r.turnState(second), cancelled)
	r.equal(r.turnState(third).Status, model.TurnQueued)
	r.equal(r.state(th), threadState{Ready: true}) // the third needs a runner
	evs := r.log(th, model.EventTurnEnded, model.EventTurnEnded)
	r.equal(evs[0].TurnID, first)
	r.sameJSON(evs[0].Data, `{"status":"cancelled","error":"cancelled"}`)
}

func TestOfferSkipsCancelledTurns(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first, second := r.submit(th), r.submit(th)
	r.cancel(first)
	r.run(r.claim(th, "r1"), full, second)
	r.equal(r.turnState(first), cancelled)
	r.log(th, model.EventTurnEnded, model.EventTurnStarted)
}

func TestCancelAParkedTurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "q", ask(`"?"`))
	r.cancel(id)
	r.settle(r.claim(l.Thread, "r2"), full)
	r.equal(r.turnState(id).Status, model.TurnCancelled)
	r.free(l.Thread, false)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked, model.EventTurnEnded)
}

// A question may stay open for days. A turn cancelled behind it ends now.
func TestCancelBehindAParkedTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second, third := r.submit(l.Thread), r.submit(l.Thread)
	r.begin(l, first, "q", ask(`"?"`))
	r.cancel(second)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.equal(r.turnState(second), cancelled)
	r.equal(r.turnState(first).Status, model.TurnParked)
	r.equal(r.turnState(third).Status, model.TurnQueued)
	r.equal(r.state(l.Thread).Owned, false)
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked, model.EventTurnEnded)
	r.equal(evs[3].TurnID, second)

	// The parked turn still wakes and finishes.
	r.answer(l.Thread, first, "q", `1`)
	l = r.claim(l.Thread, "r2")
	r.run(l, full, first)
	next, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn, third)
}

func TestCancelledTurnThatLostItsRunner(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.cancel(id)
	r.settle(r.lose(l.Thread, "r2"), full)
	r.equal(r.turnState(id).Status, model.TurnCancelled)
	r.free(l.Thread, false)
}

func TestEndCancelsChildrenAndWakesParent(t *testing.T) {
	r := newRig(t)
	root, rootTurn := r.running(full)
	mid := r.spawn(root, rootTurn, "mid")
	r.begin(root, rootTurn, "j", join(mid))
	r.free(root.Thread, false)

	ml, midTurn := r.start(mid, "m")
	queued, running, ended := r.spawn(ml, midTurn, "a"), r.spawn(ml, midTurn, "b"), r.spawn(ml, midTurn, "c")
	r.finish(ended, model.TurnDone, `1`, "")
	leaf, leafTurn := r.start(running, "leaf")

	_, err := r.turns.End(r.ctx, ml, midTurn, model.TurnFailed, nil, "gave up", nil)
	r.ok(err)
	r.free(root.Thread, true) // its child ended
	r.equal(r.state(queued), threadState{Ready: true, Settle: true})
	r.equal(r.state(ended), threadState{Owned: true, Idle: true}) // its runner keeps it
	r.equal(r.turnState(leafTurn), turnState{Status: model.TurnRunning, Attempts: 1, Cancel: true})
	states, err := r.turns.Renew(r.ctx, []model.Lease{leaf}) // how the leaf's runner hears it
	r.ok(err)
	r.equal(states, []model.LeaseState{{Thread: running, CancelledTurn: leafTurn, RunningTurn: leafTurn}})

	r.settle(r.claim(queued, "engine"), nil)
	r.log(queued, model.EventTurnEnded)
	r.equal(r.count(`SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'child_done'`, root.Thread), 1)
}

// Only the children that the ended turn spawned are cancelled.
func TestEndLeavesOtherTurnsChildren(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	one := r.spawn(l, first, "a")
	_, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.accept(l, full, second)
	two := r.spawn(l, second, "a") // the same key in another turn is another child
	if one == two {
		t.Fatal("two turns share a child")
	}
	r.equal(r.state(one).Settle, true)
	r.equal(r.state(two).Settle, false)
	_, err = r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil) // a repeat for the first turn
	r.ok(err)
	r.equal(r.state(two).Settle, false)
}

// End offers the next turn and starts nothing. Its answer can get lost.
func TestEndOffersTheNextTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second, third := r.submit(l.Thread), r.submit(l.Thread)
	r.cancel(second)
	for range 2 { // the answer to the first call was lost
		o, err := r.turns.End(r.ctx, l, first, model.TurnDone, json.RawMessage(`{"r":1}`), "", nil)
		r.ok(err)
		r.equal(o, &model.Offer{Lease: l, Turn: third, Runtime: runtimeName, TTL: time.Minute})
		r.equal(r.turnState(third), turnState{Status: model.TurnQueued})
		r.equal(r.state(l.Thread), threadState{Owned: true, Idle: true, Ready: true})
		r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnEnded)
	}
	a := r.accept(l, full, third)
	r.equal([]any{a.Attempt, a.Thread.LastSeq}, []any{1, int64(4)})
	// Even a repeat that comes now changes nothing.
	r.end(l, first, model.TurnDone)
	r.equal(r.state(l.Thread), threadState{Owned: true, Ready: true})
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnEnded, model.EventTurnStarted)
	r.equal(evs[1].TurnID, first)
	r.sameJSON(evs[1].Data, `{"status":"done","result":{"r":1}}`)
	r.equal(evs[2].TurnID, second)
	r.equal(evs[3].TurnID, third)
	r.equal(r.turnState(second), cancelled)

	// It has the runtime's abilities: it can park.
	r.equal(r.begin(l, third, "q", ask(`"?"`)), model.Outcome{Parked: true})
}

func TestEndHoldsTheThread(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	for range 2 { // the answer to the first call was lost
		r.end(l, id, model.TurnDone)
		r.held(l)
	}
	r.equal(r.turnState(id).Status, model.TurnDone)
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded)
}

func TestEndRefusesBadInput(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	queued := r.submit(l.Thread)
	for _, s := range []model.TurnStatus{"", model.TurnQueued, model.TurnRunning, model.TurnParked, "finished"} {
		_, err := r.turns.End(r.ctx, l, id, s, nil, "", nil)
		r.is(err, model.ErrInvalid)
	}
	_, err := r.turns.End(r.ctx, l, id, model.TurnDone, json.RawMessage(`{`), "", nil)
	r.is(err, model.ErrInvalid)
	_, err = r.turns.End(r.ctx, l, queued, model.TurnDone, nil, "", nil)
	r.is(err, model.ErrInvalid)
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.log(l.Thread, model.EventTurnStarted)
}

// A result can come after the lease ran out. The turn that is offered with the
// answer then has a whole lease, as the offer says, and nobody else gets it.
func TestEndExtendsTheLease(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.submit(l.Thread)
	r.expire(l.Thread)
	next, err := r.turns.End(r.ctx, l, id, model.TurnDone, nil, "", nil)
	r.ok(err)
	if p, err := r.st.Peek(r.ctx, l.Thread); err != nil || p.LeaseExpired || next == nil {
		t.Fatalf("the thread is %+v, %v, and the offer %+v; want a whole lease", p, err, next)
	}
}

// A check that fails by a mistake loses the pieces that it was about, and no more.
func TestMistakeInACheckOfEarlyText(t *testing.T) {
	wrong := true
	check, _ := turn.EarlyChecks(func(_ context.Context, keys []store.TextKey) ([]store.TextState, error) {
		if wrong {
			wrong = false
			panic("a mistake of the test")
		}
		return make([]store.TextState, len(keys)), nil
	})
	if _, err := check(t.Context(), store.TextKey{}); err == nil {
		t.Error("the check with the mistake let its piece pass")
	}
	if _, err := check(t.Context(), store.TextKey{}); err != nil {
		t.Errorf("the next check: %v", err)
	}
}
