// Package turn is the life of a turn from claim to end: start, begin and
// commit a step, park and wake, count attempts, take over, and the
// fallback for a missing capability. Every write goes through a fenced
// transaction of the store.
package turn

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/tree"
)

// Options are the engine's limits.
type Options struct {
	LeaseTTL    time.Duration
	MaxAttempts int
	Tree        model.TreeLimits
	// WaitRetry is how long a runtime that can't park waits before it asks
	// again.
	WaitRetry time.Duration
	// HoldLimit is how long a question may hold a runtime that can't park.
	// Then the ask fails.
	HoldLimit time.Duration
	Logger    *slog.Logger
}

// Turns runs turns on a store.
type Turns struct {
	st    store.Store
	o     Options
	early checks // of early text
}

// New checks the options.
func New(st store.Store, o Options) (*Turns, error) {
	if o.LeaseTTL <= 0 || o.MaxAttempts < 1 {
		return nil, fmt.Errorf("the lease TTL and the attempt limit must be positive")
	}
	if o.WaitRetry <= 0 {
		o.WaitRetry = time.Second
	}
	if o.HoldLimit <= 0 {
		o.HoldLimit = 15 * time.Minute
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Turns{st: st, o: o, early: checks{ask: st.TextSteps}}, nil
}

// Runtime is what a runner declared about the runtime that will run a
// thread.
type Runtime struct {
	Version string
	Caps    model.Capabilities
}

// Assignment gives a runner a thread and the turn to run.
type Assignment struct {
	Lease   model.Lease
	Thread  model.Thread
	Refs    map[string]model.Ref
	Turn    model.Turn
	Attempt int
	TTL     time.Duration
}

// Advance works on a thread that was just claimed, under that lease. It
// ends turns that must end without a runner: cancelled ones, and ones that
// lost too many runners. Then it starts the thread's next turn for rt and
// returns it, or releases the thread and returns nil. With rt nil it only
// settles and releases.
func (t *Turns) Advance(ctx context.Context, l model.Lease, rt *Runtime) (*Assignment, error) {
	var out *Assignment
	var lost *model.Turn // that a runner was lost on
	var th model.Thread
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) error {
		th = f.Thread()
		a, was, err := t.advance(ctx, f, l, rt)
		out, lost = a, was
		return err
	})
	if err != nil {
		return nil, err
	}
	if lost != nil {
		attrs := []any{"thread", th.ID, "turn", lost.ID, "tenant", th.Scope.Tenant(), "runtime", th.Runtime, "attempts", lost.Attempts}
		if out != nil && out.Turn.ID == lost.ID {
			t.o.Logger.Warn("turn: a turn lost its runner, and another one takes it over", append(attrs, "runner", l.Owner)...)
		} else {
			t.o.Logger.Warn("turn: a turn lost its runner for the last time and has failed", append(attrs, "max_attempts", t.o.MaxAttempts)...)
		}
	}
	return out, nil
}

// advance also returns the turn that a runner was lost on, if that was the
// reason to go on with it or to fail it.
func (t *Turns) advance(ctx context.Context, f store.Fenced, l model.Lease, rt *Runtime) (_ *Assignment, lost *model.Turn, _ error) {
	for {
		// Each time around, because the end of a turn can queue steer input
		// that was cancelled.
		if err := t.endCancelled(ctx, f); err != nil {
			return nil, nil, err
		}
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return nil, nil, err
		}
		if head == nil {
			return nil, lost, f.Release(ctx, false)
		}
		lostRunner := head.Status == model.TurnRunning
		switch {
		case head.CancelRequested:
			err = t.end(ctx, f, *head, model.TurnCancelled, nil, "cancelled")
		case head.Status == model.TurnParked && !head.Resume:
			// The thread was ready for another reason, which is settled now.
			// What the turn waits for makes it ready again.
			return nil, lost, f.Release(ctx, false)
		case lostRunner && head.Attempts >= t.o.MaxAttempts:
			lost = head
			err = t.end(ctx, f, *head, model.TurnFailed, nil,
				fmt.Sprintf("the turn lost its runner %d times, which is the limit", head.Attempts))
		case rt == nil || (head.RuntimeVersion != "" && head.RuntimeVersion != rt.Version):
			// Nobody here can run it. Give it up and leave it ready, for an
			// instance that has a runner for it.
			return nil, lost, f.Release(ctx, true)
		case lostRunner && !rt.Caps.Replay:
			lost = head
			err = t.end(ctx, f, *head, model.TurnFailed, nil,
				"the turn lost its runner and its runtime can't replay")
		default:
			if lostRunner {
				lost = head
			}
			a, err := t.start(ctx, f, l, *head, *rt)
			return a, lost, err
		}
		if err != nil {
			return nil, nil, err
		}
	}
}

func (t *Turns) start(ctx context.Context, f store.Fenced, l model.Lease, head model.Turn, rt Runtime) (*Assignment, error) {
	n, err := f.StartTurn(ctx, head.ID, rt.Version, rt.Caps)
	if err != nil {
		return nil, err
	}
	last, err := f.Append(ctx, head.ID, "", event(model.EventTurnStarted, map[string]any{"attempt": n, "input": list(head.Input)}))
	if err != nil {
		return nil, err
	}
	return t.assignment(ctx, f, l, head, n, last)
}

func (t *Turns) assignment(ctx context.Context, f store.Fenced, l model.Lease, head model.Turn, attempt int, lastSeq int64) (*Assignment, error) {
	refs, err := f.Refs(ctx)
	if err != nil {
		return nil, err
	}
	th := f.Thread()
	th.LastSeq = lastSeq
	return &Assignment{Lease: l, Thread: th, Refs: refs, Turn: head, Attempt: attempt, TTL: t.o.LeaseTTL}, nil
}

// Settle ends the queued turns of a thread that were cancelled while its
// runner works on another one. botcore writes that under the runner's lease, as
// it does with everything the runner sends.
func (t *Turns) Settle(ctx context.Context, l model.Lease) error {
	return t.st.Fenced(ctx, l, func(f store.Fenced) error {
		if err := t.endCancelled(ctx, f); err != nil {
			return err
		}
		return f.Settled(ctx)
	})
}

// endCancelled ends the queued turns that were cancelled, wherever they
// are in the queue. A cancelled turn behind a parked or a running one must
// not wait for it.
func (t *Turns) endCancelled(ctx context.Context, f store.Fenced) error {
	turns, err := f.CancelledTurns(ctx)
	if err != nil {
		return err
	}
	for _, c := range turns {
		if err := t.end(ctx, f, c, model.TurnCancelled, nil, "cancelled"); err != nil {
			return err
		}
	}
	return nil
}

// end stores a turn's end, its event, new turns for the steer input nobody
// took, the cancel of the children it spawned and the news for its parent.
// It needs a transaction that locked the children first, except for a queued
// turn, which has none.
func (t *Turns) end(ctx context.Context, f store.Fenced, turn model.Turn, status model.TurnStatus, result json.RawMessage, errMsg string) error {
	if err := f.EndTurn(ctx, turn.ID, status, result, errMsg); err != nil {
		return err
	}
	data := map[string]any{"status": status}
	if len(result) > 0 {
		data["result"] = result
	}
	if errMsg != "" {
		data["error"] = errMsg
	}
	if _, err := f.Append(ctx, turn.ID, "", event(model.EventTurnEnded, data)); err != nil {
		return err
	}
	if err := f.RequeueSteer(ctx, turn.ID); err != nil {
		return err
	}
	// A turn that can't park can't wait for its children, so its regular
	// end is no reason to stop them. They report with a new turn.
	if turn.Status != model.TurnQueued && (status != model.TurnDone || turn.CanPark) {
		if err := f.CancelChildren(ctx, turn.ID); err != nil {
			return err
		}
	}
	return f.NotifyParent(ctx, turn.ID)
}

// End ends a running turn for its runner, stores jobs for the outbox with
// that, and hands over the thread's next
// turn under the same lease. Without one, the runner goes on holding the
// thread, idle. A repeat for a turn that already ended starts and stores
// nothing: it returns the next turn if the first call started one.
func (t *Turns) End(ctx context.Context, l model.Lease, turnID string, status model.TurnStatus, result json.RawMessage, errMsg string, jobs []model.OutboxJob) (*Assignment, error) {
	if !status.Ended() {
		return nil, fmt.Errorf("%w: a turn ends as done, failed or cancelled, not %q", model.ErrInvalid, status)
	}
	if len(result) > 0 && !json.Valid(result) {
		return nil, fmt.Errorf("%w: the turn's result is not JSON", model.ErrInvalid)
	}
	if err := checkJobs(jobs); err != nil {
		return nil, err
	}
	var out *Assignment
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) error {
		out = nil
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		ends := cur.Status == model.TurnRunning
		if !ends && !cur.Status.Ended() {
			return fmt.Errorf("%w: turn %s is %s, not running", model.ErrInvalid, turnID, cur.Status)
		}
		if ends {
			if err := t.end(ctx, f, cur, status, result, errMsg); err != nil {
				return err
			}
			if err := f.Outbox(ctx, turnID, jobs); err != nil {
				return err
			}
		}
		// The same runner and runtime carry on, so what the turn that just
		// ended ran on holds. A repeat can arrive after the runner has
		// given up on it, and then nobody would run what it starts.
		rt := Runtime{Version: cur.RuntimeVersion, Caps: model.Capabilities{Park: cur.CanPark, Steer: cur.CanSteer}}
		out, err = t.next(ctx, f, l, turnID, rt, ends)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Next starts the next turn of a thread that its runner holds between
// turns, and returns it. Without one, the runner goes on holding the
// thread.
//
// last is the last turn the runner ran. A queued turn starts only if that is
// the newest turn the thread has started. So a request that arrives after
// the runner has moved on doesn't start a turn whose answer nobody reads. If
// the newest is another one that runs under this lease, the answer that
// carried it was lost, and it is returned again.
func (t *Turns) Next(ctx context.Context, l model.Lease, last string, rt Runtime) (*Assignment, error) {
	var out *Assignment
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) (err error) {
		newest, err := f.LastStarted(ctx)
		if err != nil {
			return err
		}
		out, err = t.next(ctx, f, l, last, rt, last != "" && last == newest)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// next ends queued turns that were cancelled and finds the turn the owner
// should run now, after last. It starts a queued one if start is set. Nil
// means the owner has nothing to run, or nothing to start with this call.
func (t *Turns) next(ctx context.Context, f store.Fenced, l model.Lease, last string, rt Runtime, start bool) (*Assignment, error) {
	if err := t.endCancelled(ctx, f); err != nil {
		return nil, err
	}
	head, err := f.HeadTurn(ctx)
	switch {
	case err != nil:
		return nil, err
	case head == nil:
		return nil, f.Hold(ctx)
	case head.Status == model.TurnRunning && head.ID != last && head.Epoch == l.Epoch && head.RuntimeVersion == rt.Version:
		// A repeat: the turn was started, and the answer was lost.
		return t.assignment(ctx, f, l, *head, head.Attempts, f.Thread().LastSeq)
	case head.Status != model.TurnQueued || !start:
		// Not this owner's to run, or not with this call.
		return nil, nil
	}
	return t.start(ctx, f, l, *head, rt)
}

// Outcome is the answer to BeginStep. Exactly one field is set.
type Outcome struct {
	Run     int         // do the work; the attempt number
	Done    *model.Step // the stored outcome: done or failed
	Unknown bool
	Parked  bool
	Wait    time.Duration
}

// Spec says what kind of step begins. Exactly one of the pointers is set,
// or none for a step whose work the runner does.
type Spec struct {
	Effect model.Effect
	Ask    *Ask
	Spawn  *Spawn
	Join   *Join
	Steer  *Steer
	// Rerun says that the runner ran this step before under the same lease,
	// and that it failed.
	Rerun bool
	// Spawnable says on which runtimes the caller may start a child. Nil allows
	// all.
	Spawnable func(runtime string) bool
}

// Ask is a question to store.
type Ask struct{ Question json.RawMessage }

// Spawn is a child to create, for a runtime or a bot.
type Spawn struct {
	Runtime string
	Bot     string
	Input   []model.Message
	Refs    map[string]string
}

// Join is a wait for children.
type Join struct{ Threads []string }

// Steer takes the input that was sent to the running turn and that no
// earlier steer step took.
type Steer struct{}

func (s Spec) kind() model.StepKind {
	switch {
	case s.Ask != nil:
		return model.KindAsk
	case s.Spawn != nil:
		return model.KindSpawn
	case s.Join != nil:
		return model.KindJoin
	case s.Steer != nil:
		return model.KindSteer
	}
	return model.KindStep
}

// Begin records the intent to run a step, or returns what the journal
// already holds. It is the one place that decides what a step does on a
// rerun.
func (t *Turns) Begin(ctx context.Context, l model.Lease, turnID, key string, spec Spec) (Outcome, error) {
	if key == "" {
		return Outcome{}, fmt.Errorf("%w: a step needs a key", model.ErrInvalid)
	}
	kind := spec.kind()
	if kind == model.KindStep && (spec.Effect < model.EffectPure || spec.Effect > model.EffectOnce) {
		return Outcome{}, fmt.Errorf("%w: step %q needs an effect: pure, idempotent or once", model.ErrInvalid, key)
	}
	if spec.Ask != nil && !json.Valid(spec.Ask.Question) {
		return Outcome{}, fmt.Errorf("%w: the question of step %q is not JSON", model.ErrInvalid, key)
	}
	var out Outcome
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		out = Outcome{}
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		if cur.Status != model.TurnRunning {
			return fmt.Errorf("%w: turn %s is %s, not running", model.ErrInvalid, turnID, cur.Status)
		}
		st, err := f.Step(ctx, turnID, key)
		if err != nil {
			return err
		}
		if st != nil && st.Kind != kind {
			return fmt.Errorf("%w: step %q was a %s step before and is a %s step now; a rerun must ask for the same steps",
				model.ErrInvalid, key, st.Kind, kind)
		}
		if st != nil && st.Final() {
			if st.State == model.StepUnknown {
				out.Unknown = true
			} else {
				out.Done = st
			}
			return nil
		}
		switch kind {
		case model.KindAsk:
			out, err = t.beginAsk(ctx, f, l, cur, key, st, spec.Ask)
		case model.KindSpawn:
			out, err = t.beginSpawn(ctx, f, l, cur, key, spec.Spawn, spec.Spawnable)
		case model.KindJoin:
			out, err = t.beginJoin(ctx, f, l, cur, key, st, spec.Join)
		case model.KindSteer:
			out, err = t.beginSteer(ctx, f, l, cur, key)
		default:
			out, err = t.beginStep(ctx, f, l, cur, key, st, spec)
		}
		return err
	})
	if err != nil {
		return Outcome{}, err
	}
	return out, nil
}

func (t *Turns) beginStep(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, spec Spec) (Outcome, error) {
	effect := spec.Effect
	if st == nil {
		s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindStep, Effect: effect,
			State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
		return Outcome{Run: 1}, f.PutStep(ctx, s)
	}
	if st.Effect != effect {
		return Outcome{}, fmt.Errorf("%w: step %q changed its effect between runs", model.ErrInvalid, key)
	}
	if st.Epoch == l.Epoch && !spec.Rerun {
		// The same runner asks again under the same lease: its first
		// request or our answer was lost on the way, and the work has not
		// run. Nothing to record.
		return Outcome{Run: st.Attempts}, nil
	}
	// Another owner began this step and never reported back, or this one ran
	// it and it failed.
	if effect == model.EffectOnce {
		st.State = model.StepUnknown
		if err := f.PutStep(ctx, *st); err != nil {
			return Outcome{}, err
		}
		_, err := f.Append(ctx, cur.ID, key, event(model.EventStepUnknown, map[string]any{}))
		return Outcome{Unknown: true}, err
	}
	st.Attempts++
	st.Epoch, st.TextEnd = l.Epoch, 0
	if err := f.PutStep(ctx, *st); err != nil {
		return Outcome{}, err
	}
	// Readers void the text the earlier run of this step produced.
	_, err := f.Append(ctx, cur.ID, key, event(model.EventStepRetried, map[string]any{"attempt": st.Attempts}))
	return Outcome{Run: st.Attempts}, err
}

func (t *Turns) beginAsk(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, ask *Ask) (Outcome, error) {
	if st == nil {
		s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindAsk, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
		if err := f.PutStep(ctx, s); err != nil {
			return Outcome{}, err
		}
		q := event(model.EventQuestion, map[string]any{"key": key, "question": ask.Question})
		if _, err := f.Append(ctx, cur.ID, key, q); err != nil {
			return Outcome{}, err
		}
		if !cur.CanPark {
			return t.holdAsk(ctx, f, cur, &s)
		}
		return t.park(ctx, f, cur, "ask", key)
	}
	answer, ok, err := f.TakeAnswer(ctx, cur.ID, key)
	if err != nil {
		return Outcome{}, err
	}
	if !ok && cur.CanPark {
		return t.park(ctx, f, cur, "ask", key)
	}
	if !ok {
		return t.holdAsk(ctx, f, cur, st)
	}
	st.State, st.Value = model.StepDone, answer
	if err := f.PutStep(ctx, *st); err != nil {
		return Outcome{}, err
	}
	a := event(model.EventAnswer, map[string]any{"key": key, "answer": answer})
	if _, err := f.Append(ctx, cur.ID, key, a); err != nil {
		return Outcome{}, err
	}
	return Outcome{Done: st}, nil
}

// holdAsk keeps the runner of a turn that can't park waiting for an answer,
// up to a limit that counts from when the question was first asked.
func (t *Turns) holdAsk(ctx context.Context, f store.Fenced, cur model.Turn, st *model.Step) (Outcome, error) {
	waited, err := f.StepAge(ctx, cur.ID, st.Key)
	if err != nil {
		return Outcome{}, err
	}
	if waited < t.o.HoldLimit {
		return Outcome{Wait: t.o.WaitRetry}, nil
	}
	st.State, st.Error = model.StepFailed, fmt.Sprintf("nobody answered within the limit of %s", t.o.HoldLimit)
	if err := f.PutStep(ctx, *st); err != nil {
		return Outcome{}, err
	}
	// Whoever shows the question learns from this that it is no longer open.
	ev := event(model.EventExpired, map[string]any{"key": st.Key, "error": st.Error})
	if _, err := f.Append(ctx, cur.ID, st.Key, ev); err != nil {
		return Outcome{}, err
	}
	return Outcome{Done: st}, nil
}

// beginSteer takes the steer input that is there now. A rerun gets the same
// messages from the journal.
func (t *Turns) beginSteer(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string) (Outcome, error) {
	input, err := f.TakeSteer(ctx, cur.ID)
	if err != nil {
		return Outcome{}, err
	}
	s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindSteer, State: model.StepDone, Attempts: 1, Epoch: l.Epoch}
	if s.Value, err = json.Marshal(list(input)); err != nil {
		return Outcome{}, err
	}
	if err := f.PutStep(ctx, s); err != nil {
		return Outcome{}, err
	}
	if len(input) > 0 {
		ev := event(model.EventTurnSteered, map[string]any{"key": key, "input": input})
		if _, err := f.Append(ctx, cur.ID, key, ev); err != nil {
			return Outcome{}, err
		}
	}
	return Outcome{Done: &s}, nil
}

func (t *Turns) beginSpawn(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, sp *Spawn, spawnable func(string) bool) (Outcome, error) {
	if (sp.Runtime == "") == (sp.Bot == "") {
		return Outcome{}, fmt.Errorf("%w: spawn %q needs a runtime or a bot, and not both", model.ErrInvalid, key)
	}
	for k, v := range sp.Refs {
		if len(v) > model.MaxRefBytes {
			return Outcome{}, fmt.Errorf("%w: ref %q is %d bytes; the limit is %d", model.ErrInvalid, k, len(v), model.MaxRefBytes)
		}
	}
	children, threads, err := f.TreeSize(ctx)
	if err != nil {
		return Outcome{}, err
	}
	if err := tree.CheckSpawn(t.o.Tree, f.Thread().Depth, children, threads); err != nil {
		return Outcome{}, err
	}
	child, err := f.Spawn(ctx, store.NewChild{Turn: cur.ID, Key: key, Runtime: sp.Runtime, Bot: sp.Bot, Input: sp.Input, Refs: sp.Refs})
	if err != nil {
		return Outcome{}, err
	}
	// Only now is the runtime of a bot known. The error undoes the child.
	if spawnable != nil && !spawnable(child.Runtime) {
		return Outcome{}, &NotSpawnable{Key: key, Runtime: sp.Runtime, Bot: sp.Bot, On: child.Runtime}
	}
	value, _ := json.Marshal(map[string]string{"thread_id": child.ID})
	s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindSpawn, State: model.StepDone, Attempts: 1, Epoch: l.Epoch, Value: value}
	if err := f.PutStep(ctx, s); err != nil {
		return Outcome{}, err
	}
	ev := event(model.EventChildSpawned, map[string]any{"key": key, "thread_id": child.ID})
	if _, err := f.Append(ctx, cur.ID, key, ev); err != nil {
		return Outcome{}, err
	}
	return Outcome{Done: &s}, nil
}

// NotSpawnable refuses a child on a runtime that Spec.Spawnable doesn't allow.
// Its text can end up in the thread's log, for everyone who reads the thread. So
// it names what the turn asked for, and neither a bot's runtime nor what the
// operator can do.
type NotSpawnable struct {
	Key          string
	Runtime, Bot string // as the turn asked
	On           string // the runtime of the child, also for a bot
}

func (e *NotSpawnable) Error() string {
	what := fmt.Sprintf("the runtime %q", e.Runtime)
	if e.Bot != "" {
		what = fmt.Sprintf("the runtime of the bot %q", e.Bot)
	}
	return fmt.Sprintf("%v: spawn %q: %s may not be spawned by this runner", model.ErrDenied, e.Key, what)
}

// Unwrap returns model.ErrDenied.
func (e *NotSpawnable) Unwrap() error { return model.ErrDenied }

func (t *Turns) beginJoin(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, j *Join) (Outcome, error) {
	if !cur.CanPark {
		return Outcome{}, &model.FixError{
			Err: fmt.Errorf("%w: join %q needs a runtime that can park", model.ErrInvalid, key),
			Fix: "this runtime can't park; child results arrive as a new turn"}
	}
	if len(j.Threads) == 0 {
		return Outcome{}, fmt.Errorf("%w: join %q names no threads", model.ErrInvalid, key)
	}
	results, err := f.Children(ctx, j.Threads)
	if err != nil {
		return Outcome{}, err
	}
	ended := true
	for _, r := range results {
		ended = ended && r.Status.Ended()
	}
	if st == nil {
		st = &model.Step{TurnID: cur.ID, Key: key, Kind: model.KindJoin, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
	}
	if !ended {
		if err := f.PutStep(ctx, *st); err != nil {
			return Outcome{}, err
		}
		return t.park(ctx, f, cur, "join", key)
	}
	st.State = model.StepDone
	st.Value, _ = json.Marshal(results)
	if err := f.PutStep(ctx, *st); err != nil {
		return Outcome{}, err
	}
	if _, err := f.Append(ctx, cur.ID, key, event(model.EventChildrenJoined, map[string]any{"results": results})); err != nil {
		return Outcome{}, err
	}
	return Outcome{Done: st}, nil
}

// park stops a turn at a question or a join. The turn is parked and the
// thread released, so nothing is held while it waits.
func (t *Turns) park(ctx context.Context, f store.Fenced, cur model.Turn, on, key string) (Outcome, error) {
	if err := f.ParkTurn(ctx, cur.ID); err != nil {
		return Outcome{}, err
	}
	if _, err := f.Append(ctx, cur.ID, key, event(model.EventTurnParked, map[string]any{"on": on, "key": key})); err != nil {
		return Outcome{}, err
	}
	// A cancel that came in while the turn ran, of this turn or of one behind
	// it, must not sleep with it. Release keeps the thread ready for that, so
	// the next claim ends what was cancelled.
	return Outcome{Parked: true}, f.Release(ctx, false)
}

// Commit stores a step's outcome with its events, refs and outbox jobs. A
// repeat for a finished step changes nothing.
func (t *Turns) Commit(ctx context.Context, l model.Lease, turnID, key string, value json.RawMessage, failure *string, events []model.NewEvent, refs map[string]string, jobs []model.OutboxJob) (int64, error) {
	if failure == nil && !json.Valid(value) {
		return 0, fmt.Errorf("%w: the result of step %q is not JSON", model.ErrInvalid, key)
	}
	for _, e := range events {
		if e.Type == "" || reserved(e.Type) {
			return 0, fmt.Errorf("%w: event type %q is empty or one of botcore's own", model.ErrInvalid, e.Type)
		}
		if len(e.Data) > 0 && !json.Valid(e.Data) {
			return 0, fmt.Errorf("%w: the data of event %q is not JSON", model.ErrInvalid, e.Type)
		}
	}
	if err := checkJobs(jobs); err != nil {
		return 0, err
	}
	var last int64
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		last = f.Thread().LastSeq
		st, err := f.Step(ctx, turnID, key)
		if err != nil {
			return err
		}
		if st == nil || st.Kind != model.KindStep {
			return fmt.Errorf("%w: step %q of turn %s has not begun", model.ErrInvalid, key, turnID)
		}
		if st.Final() {
			return nil
		}
		// The lease outlives a turn, so the fence alone would let a late
		// commit for an ended turn through.
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		if cur.Status != model.TurnRunning {
			return fmt.Errorf("%w: turn %s is %s, not running", model.ErrInvalid, turnID, cur.Status)
		}
		if failure != nil {
			st.State, st.Error = model.StepFailed, *failure
		} else {
			st.State, st.Value = model.StepDone, value
		}
		if err := f.PutStep(ctx, *st); err != nil {
			return err
		}
		if len(events) > 0 {
			if last, err = f.Append(ctx, turnID, key, events...); err != nil {
				return err
			}
		}
		if len(refs) > 0 {
			if err := f.SaveRefs(ctx, refs); err != nil {
				return err
			}
		}
		if len(jobs) > 0 {
			return f.Outbox(ctx, turnID, jobs)
		}
		return nil
	})
	return last, err
}

func checkJobs(jobs []model.OutboxJob) error {
	for _, j := range jobs {
		if j.Queue == "" {
			return fmt.Errorf("%w: an outbox job names no queue", model.ErrInvalid)
		}
		if len(j.Data) > 0 && !json.Valid(j.Data) {
			return fmt.Errorf("%w: the data of an outbox job for queue %q is not JSON", model.ErrInvalid, j.Queue)
		}
	}
	return nil
}

// SaveRefs stores refs outside a step. With release, it gives the thread up
// in the same transaction. The thread stays ready if it has a turn to run,
// and one that is still running is then a turn that lost its runner.
// unstarted names a turn that the runner was given and never began. If that
// turn has no step, it is queued again, its attempt doesn't count, and the log
// says that the start was undone.
func (t *Turns) SaveRefs(ctx context.Context, l model.Lease, refs map[string]string, release bool, unstarted string) (int64, error) {
	var last int64
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		last = f.Thread().LastSeq
		if err := f.SaveRefs(ctx, refs); err != nil || !release {
			return err
		}
		undone, err := f.UnstartTurn(ctx, unstarted)
		if err != nil {
			return err
		}
		if undone > 0 {
			if last, err = f.Append(ctx, unstarted, "", event(model.EventTurnRequeued, map[string]any{"attempt": undone})); err != nil {
				return err
			}
		}
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		return f.Release(ctx, head != nil)
	})
	return last, err
}

// Renew extends leases.
func (t *Turns) Renew(ctx context.Context, leases []model.Lease) ([]store.LeaseState, error) {
	return t.st.Renew(ctx, leases, t.o.LeaseTTL)
}

func event(typ string, data any) model.NewEvent {
	b, _ := json.Marshal(data)
	return model.NewEvent{Type: typ, Data: b}
}

// list is input as a JSON array, never null.
func list(input []model.Message) []model.Message {
	if input == nil {
		return []model.Message{}
	}
	return input
}

// reserved reports whether an event type is one botcore writes itself.
func reserved(typ string) bool {
	for _, p := range []string{"turn.", "step.", "child.", "question."} {
		if strings.HasPrefix(typ, p) {
			return true
		}
	}
	return typ == model.EventQuestion || typ == model.EventAnswer
}
