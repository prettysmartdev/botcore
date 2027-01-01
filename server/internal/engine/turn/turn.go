// Package turn is the life of a turn from claim to end: offer, start, begin and
// commit a step, park and wake, count attempts, take over, and the
// fallback for a missing capability. Every write goes through a fenced
// transaction of the store.
package turn

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tree"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// Options are the engine's limits. All of them are needed.
type Options struct {
	LeaseTTL    time.Duration
	MaxAttempts int
	Tree        model.TreeLimits
	// WaitRetry is how long a runtime that can't park waits before it asks
	// again.
	WaitRetry time.Duration
	// AskLimit is how long a question may hold a runtime that can't park.
	// Then the ask fails.
	AskLimit time.Duration
	Logger   *slog.Logger
	// Tracer is off if it is nil.
	Tracer *telemetry.Tracer
}

// Turns runs turns on a store.
type Turns struct {
	st    store.Store
	o     Options
	early *checks // of early text
}

// New checks the options.
func New(st store.Store, o Options) (*Turns, error) {
	if o.LeaseTTL <= 0 || o.MaxAttempts < 1 {
		return nil, fmt.Errorf("the lease TTL and the attempt limit must be positive")
	}
	if err := cmp.Or(config.Need("the wait of a runtime that can't park", o.WaitRetry),
		config.Need("the time that a question may hold a runner", o.AskLimit)); err != nil {
		return nil, err
	}
	if o.Logger == nil {
		return nil, errors.New("the turns need a logger")
	}
	return &Turns{st: st, o: o, early: newChecks(st.TextSteps, o.Logger)}, nil
}

// Close waits until nothing goes on for calls that have left. The caller closes the
// store after that.
func (t *Turns) Close() { t.early.tasks.Close() }

// OfferFor is how long the lease of a claim lasts at most. Accepting the turn
// extends it. So a turn whose offer reached nobody doesn't wait for long.
const OfferFor = 10 * time.Second

// OfferTTL is how long the lease of a claim is to last.
func (t *Turns) OfferTTL() time.Duration { return min(t.o.LeaseTTL, OfferFor) }

// Offer works on a thread that was just claimed, under that lease. It ends
// turns that must end without a runner: cancelled ones, and ones that lost too
// many runners. Then it returns the thread's next turn as an offer to a runner
// with rt, which starts nothing and counts nothing. Or it releases the thread
// and returns nil. With rt nil it only settles and releases.
func (t *Turns) Offer(ctx context.Context, l model.Lease, rt *model.RuntimeInfo) (*model.Offer, error) {
	var out *model.Offer
	err := t.settling(ctx, l, rt, func(f store.Fenced, head *model.Turn) error {
		out = nil
		switch {
		case !waits(head):
			return f.Release(ctx, false)
		case rt == nil || !fits(head, *rt):
			// Nobody here can run it. Give it up and leave it ready, for an
			// instance that has a runner for it.
			return f.Release(ctx, true)
		}
		out = offer(f, l, head, t.OfferTTL())
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Accept starts a turn that was offered under the lease, for a runner with rt,
// and extends the lease. This is the only way in which a turn starts, and an
// attempt counts from here. A repeat gets the same assignment again, because the
// answer to the first may have been lost.
//
// If the turn is not to be run any more, the assignment is nil. Then either
// another turn waits and is offered, or the runner holds the thread idle.
func (t *Turns) Accept(ctx context.Context, l model.Lease, turnID string, rt model.RuntimeInfo) (*model.Assignment, *model.Offer, error) {
	if turnID == "" {
		return nil, nil, fmt.Errorf("%w: accepting names the turn that was offered", model.ErrInvalid)
	}
	var out *model.Assignment
	var next *model.Offer
	var lost *model.Turn // that this runner takes over
	var th model.Thread
	unfit := false
	began := t.o.Tracer.Now()
	err := t.settling(ctx, l, &rt, func(f store.Fenced, head *model.Turn) (err error) {
		out, next, lost, th, unfit = nil, nil, nil, f.Thread(), false
		switch {
		case accepted(head, l) && head.ID != turnID:
			return nil // a late repeat, and the runner has moved on
		case accepted(head, l):
			out, err = t.assignment(ctx, f, l, *head, head.Attempts, th.LastSeq)
		case !waits(head) || head.ID != turnID:
			next, err = t.keepIdle(ctx, f, l, head)
		case !fits(head, rt):
			unfit = true
			return f.Release(ctx, true)
		default:
			if head.Status == model.TurnRunning {
				lost = head
			}
			out, err = t.start(ctx, f, l, *head, rt)
		}
		if err != nil {
			return err
		}
		return f.Extend(ctx, t.o.LeaseTTL)
	})
	if err != nil {
		return nil, nil, err
	}
	if unfit {
		return nil, nil, fmt.Errorf("%w: turn %s of thread %s began on another version of its runtime, so the thread was given up",
			model.ErrLeaseLost, turnID, l.Thread)
	}
	t.Offered(began, next, OfferHeld)
	if lost != nil {
		level, what := slog.LevelWarn, "turn: a turn lost its runner, and another one takes it over"
		if handedBack(*lost) {
			level, what = slog.LevelInfo, "turn: a turn goes on with another runner, after one that stopped had handed it back"
		}
		t.o.Logger.Log(telemetry.Resume(ctx, lost.Trace), level, what, append(about(th, lost), "runner", l.Owner)...)
	}
	return out, next, nil
}

// settling runs fn in a transaction on the thread and its tree, after it has
// ended the turns that must end without running. fn gets the head turn, or nil if
// there is none.
func (t *Turns) settling(ctx context.Context, l model.Lease, rt *model.RuntimeInfo, fn func(f store.Fenced, head *model.Turn) error) error {
	var failed *model.Turn
	var th model.Thread
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) error {
		var head *model.Turn
		var err error
		th = f.Thread()
		if head, failed, err = t.settle(ctx, f, l, rt); err != nil {
			return err
		}
		return fn(f, head)
	})
	if err == nil && failed != nil {
		t.o.Logger.WarnContext(telemetry.Resume(ctx, failed.Trace), "turn: a turn lost its runner for the last time and has failed", append(about(th, failed), "max_attempts", t.o.MaxAttempts)...)
	}
	return err
}

// about names a turn in the log.
func about(th model.Thread, turn *model.Turn) []any {
	return []any{"thread", th.ID, "turn", turn.ID, "tenant", th.Scope.Tenant(), "runtime", th.Runtime, "attempts", turn.Attempts}
}

// settle ends every turn that must end without running: cancelled ones, those
// that lost too many runners, and those that lost one and that rt can't replay.
// It returns the head turn then, if there is one, and the turn that it failed. A
// head that is accepted under this lease is left alone, because its runner ends
// it.
func (t *Turns) settle(ctx context.Context, f store.Fenced, l model.Lease, rt *model.RuntimeInfo) (head, failed *model.Turn, err error) {
	for {
		// Each time around, because the end of a turn can queue steer input
		// that was cancelled.
		if err := t.endCancelled(ctx, f); err != nil {
			return nil, nil, err
		}
		head, err := f.HeadTurn(ctx)
		if err != nil || head == nil || accepted(head, l) {
			return head, failed, err
		}
		lostRunner := head.Status == model.TurnRunning
		switch {
		case head.CancelRequested:
			err = t.end(ctx, f, *head, model.TurnCancelled, nil, "cancelled")
		case lostRunner && head.Attempts >= t.o.MaxAttempts:
			failed = head
			err = t.end(ctx, f, *head, model.TurnFailed, nil,
				fmt.Sprintf("the turn lost its runner %d times, which is the limit", head.Attempts))
		case lostRunner && rt != nil && fits(head, *rt) && !rt.Caps.Replay:
			failed = head
			err = t.end(ctx, f, *head, model.TurnFailed, nil,
				"the turn lost its runner and its runtime can't replay")
		default:
			return head, failed, nil
		}
		if err != nil {
			return nil, nil, err
		}
	}
}

// accepted reports whether the owner of the lease runs the turn. One that is
// running under any other lease has lost its runner.
func accepted(head *model.Turn, l model.Lease) bool {
	return head != nil && head.Status == model.TurnRunning && head.Epoch == l.Epoch
}

// handedBack reports whether the last runner of a running turn stopped in order and
// said so, and the start didn't count.
func handedBack(turn model.Turn) bool { return turn.Status == model.TurnRunning && turn.Epoch == 0 }

// notRunning refuses what only the runner of a turn may do with it.
func notRunning(turn model.Turn) error {
	if turn.Status == model.TurnRunning {
		return fmt.Errorf("%w: turn %s has not been accepted under this lease", model.ErrInvalid, turn.ID)
	}
	return fmt.Errorf("%w: turn %s is %s, not running", model.ErrInvalid, turn.ID, turn.Status)
}

// waits reports whether the head turn, which is not accepted, is one to run. If
// it is parked and has no reason to go on, the thread was ready for something
// else, which is settled now. What the turn waits for makes it ready again.
func waits(head *model.Turn) bool {
	return head != nil && (head.Status != model.TurnParked || head.Resume)
}

// fits reports whether the runtime has the version that the turn began on.
func fits(head *model.Turn, rt model.RuntimeInfo) bool {
	return head.RuntimeVersion == "" || head.RuntimeVersion == rt.Version
}

func offer(f store.Fenced, l model.Lease, head *model.Turn, ttl time.Duration) *model.Offer {
	return &model.Offer{Lease: l, Turn: head.ID, Runtime: f.Thread().Runtime, TTL: ttl, Trace: head.Trace}
}

// keepIdle has the owner keep the thread with no turn running, and offers it the head
// turn, which is not accepted, if that waits.
func (t *Turns) keepIdle(ctx context.Context, f store.Fenced, l model.Lease, head *model.Turn) (*model.Offer, error) {
	ready := waits(head)
	if err := f.KeepIdle(ctx, ready); err != nil || !ready {
		return nil, err
	}
	return offer(f, l, head, t.o.LeaseTTL), nil
}

// Withdraw takes a thread back from a runner that may never have heard of the
// offer, and leaves it ready. It does nothing if the runner has accepted a turn
// under the lease, or holds the thread idle. So it is safe when nobody knows
// what the runner got: if it did hear of the offer and accepts it now, it is
// told that the lease is lost.
func (t *Turns) Withdraw(ctx context.Context, l model.Lease) error {
	p, err := t.st.Peek(ctx, l.Thread)
	if errors.Is(err, model.ErrNotFound) || err == nil && (p.Epoch != l.Epoch || p.Owner != l.Owner || p.Idle || p.Accepted) {
		return nil // most were accepted long ago, and that needs no lock
	}
	if err != nil {
		return err
	}
	err = t.st.Fenced(ctx, l, func(f store.Fenced) error {
		head, err := f.HeadTurn(ctx)
		if err != nil || accepted(head, l) {
			return err
		}
		idle, err := f.Idle(ctx)
		if err != nil || idle {
			return err
		}
		return f.Release(ctx, waits(head))
	})
	if errors.Is(err, model.ErrLeaseLost) {
		return nil
	}
	return err
}

func (t *Turns) start(ctx context.Context, f store.Fenced, l model.Lease, head model.Turn, rt model.RuntimeInfo) (*model.Assignment, error) {
	started, err := f.StartTurn(ctx, head.ID, rt.Version, rt.Caps)
	if err != nil {
		return nil, err
	}
	last, err := f.Append(ctx, head.ID, "", event(model.EventTurnStarted, map[string]any{"attempt": started.Attempt, "input": list(head.Input)}))
	if err != nil {
		return nil, err
	}
	return t.assignment(ctx, f, l, head, started.Attempt, last)
}

func (t *Turns) assignment(ctx context.Context, f store.Fenced, l model.Lease, head model.Turn, attempt int, lastSeq int64) (*model.Assignment, error) {
	refs, err := f.Refs(ctx)
	if err != nil {
		return nil, err
	}
	th := f.Thread()
	th.LastSeq = lastSeq
	return &model.Assignment{Lease: l, Thread: th, Refs: refs, Turn: head, Attempt: attempt, TTL: t.o.LeaseTTL}, nil
}

// Settle ends the queued turns of a thread that were cancelled while its
// runner works on another one. botcore writes that under the runner's lease, as
// it does with everything the runner sends.
func (t *Turns) Settle(ctx context.Context, l model.Lease) error {
	return t.st.FencedTree(ctx, l, func(f store.Fenced) error {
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
// It needs a transaction that has the parent and the children locked.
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
	if tree.EndCancelsChildren(turn.Status, status, turn.CanPark) {
		if err := f.CancelChildren(ctx, turn.ID); err != nil {
			return err
		}
	}
	return f.NotifyParent(ctx, turn.ID)
}

// End ends a running turn for its runner, stores jobs for the outbox with
// that, and offers the thread's next turn under the same lease. Either way, the
// runner goes on holding the thread, idle until it accepts a turn. A repeat for a
// turn that already ended stores nothing, and offers what waits now.
func (t *Turns) End(ctx context.Context, l model.Lease, turnID string, status model.TurnStatus, result json.RawMessage, errMsg string, jobs []model.OutboxJob) (*model.Offer, error) {
	if !status.Ended() {
		return nil, fmt.Errorf("%w: a turn ends as done, failed or cancelled, not %q", model.ErrInvalid, status)
	}
	if len(result) > 0 && !json.Valid(result) {
		return nil, fmt.Errorf("%w: the turn's result is not JSON", model.ErrInvalid)
	}
	if err := model.CheckJobs(jobs); err != nil {
		return nil, err
	}
	var out *model.Offer
	began := t.o.Tracer.Now()
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) error {
		out = nil
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		switch {
		case accepted(&cur, l):
			if err := t.end(ctx, f, cur, status, result, errMsg); err != nil {
				return err
			}
			if err := f.Outbox(ctx, turnID, jobs); err != nil {
				return err
			}
			// The lease may be about to run out, or have run out. The next
			// turn is offered for a whole one.
			if err := f.Extend(ctx, t.o.LeaseTTL); err != nil {
				return err
			}
		case !cur.Status.Ended():
			return notRunning(cur)
		}
		// Nothing is lost here that would have to fail: only the turn that has
		// just ended could have been running.
		out, err = t.next(ctx, f, l, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	t.Offered(began, out, OfferHeld)
	return out, nil
}

// Next offers the next turn of a thread that its runner holds between turns.
// Without one, the runner goes on holding the thread. It starts nothing, so a
// request that arrives late does no harm.
func (t *Turns) Next(ctx context.Context, l model.Lease, rt model.RuntimeInfo) (*model.Offer, error) {
	var out *model.Offer
	began := t.o.Tracer.Now()
	err := t.st.FencedTree(ctx, l, func(f store.Fenced) (err error) {
		out, err = t.next(ctx, f, l, &rt)
		return err
	})
	if err != nil {
		return nil, err
	}
	t.Offered(began, out, OfferHeld)
	return out, nil
}

// next settles the thread and offers its owner the turn that waits. Nil means
// that none does, or that the owner is running one: this is a late repeat then,
// and must not make the thread idle.
func (t *Turns) next(ctx context.Context, f store.Fenced, l model.Lease, rt *model.RuntimeInfo) (*model.Offer, error) {
	head, _, err := t.settle(ctx, f, l, rt)
	if err != nil || accepted(head, l) {
		return nil, err
	}
	return t.keepIdle(ctx, f, l, head)
}

// Begin records the intent to run a step, or returns what the journal
// already holds. It is the one place that decides what a step does on a
// rerun. spawnable says on which runtimes the caller may start a child. Nil
// allows all.
func (t *Turns) Begin(ctx context.Context, l model.Lease, turnID, key string, spec model.StepSpec, spawnable func(runtime string) bool) (model.Outcome, error) {
	if key == "" {
		return model.Outcome{}, fmt.Errorf("%w: a step needs a key", model.ErrInvalid)
	}
	kind := spec.Kind()
	if kind == model.KindStep && (spec.Effect < model.EffectPure || spec.Effect > model.EffectOnce) {
		return model.Outcome{}, fmt.Errorf("%w: step %q needs an effect: pure, idempotent or once", model.ErrInvalid, key)
	}
	if spec.Ask != nil && !json.Valid(spec.Ask.Question) {
		return model.Outcome{}, fmt.Errorf("%w: the question of step %q is not JSON", model.ErrInvalid, key)
	}
	var out model.Outcome
	var refused error // which is stored too
	var child telemetry.Span
	var of telemetry.Attrs // whose thread the child is, which the span hears after the commit
	n := t.notes()
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		f = n.in(f)
		// The span of a try that was rolled back is never ended, and so not recorded.
		out, refused, child = model.Outcome{}, nil, telemetry.Span{}
		cur, err := f.Turn(ctx, turnID)
		if err != nil {
			return err
		}
		if !accepted(&cur, l) {
			return notRunning(cur)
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
			switch {
			case st.State == model.StepUnknown:
				out.Unknown = true
			case kind == model.KindSpawn && st.State == model.StepFailed:
				refused = overLimit(st.Error)
			default:
				out.Done = st
			}
			return nil
		}
		switch kind {
		case model.KindAsk:
			out, err = t.beginAsk(ctx, f, l, cur, key, st, spec.Ask)
		case model.KindSpawn:
			out, child, of, refused, err = t.beginSpawn(ctx, f, l, cur, key, spec.Spawn, spawnable)
		case model.KindJoin:
			out, err = t.beginJoin(ctx, f, l, cur, key, st, spec.Join)
		case model.KindSteer:
			out, err = t.beginSteer(ctx, f, l, cur, key)
		default:
			out, err = t.beginStep(ctx, f, l, cur, key, st, spec)
		}
		return err
	})
	if err == nil {
		child.Set(of)
		child.End()
		n.begun(ctx, kind, spec.Effect, out, refused, child)
	}
	if err = cmp.Or(err, refused); err != nil {
		return model.Outcome{}, err
	}
	return out, nil
}

func (t *Turns) beginStep(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, spec model.StepSpec) (model.Outcome, error) {
	effect := spec.Effect
	if st == nil {
		s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindStep, Effect: effect,
			State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
		return model.Outcome{Run: 1}, f.PutStep(ctx, s)
	}
	if st.Effect != effect {
		return model.Outcome{}, fmt.Errorf("%w: step %q changed its effect between runs", model.ErrInvalid, key)
	}
	if st.Epoch == l.Epoch && !spec.Rerun {
		// The same runner asks again under the same lease: its first
		// request or our answer was lost on the way, and the work has not
		// run. Nothing to record.
		return model.Outcome{Run: st.Attempts}, nil
	}
	// Another owner began this step and never reported back, or this one ran
	// it and it failed.
	if effect == model.EffectOnce {
		st.State = model.StepUnknown
		if err := f.PutStep(ctx, *st); err != nil {
			return model.Outcome{}, err
		}
		_, err := f.Append(ctx, cur.ID, key, event(model.EventStepUnknown, map[string]any{}))
		return model.Outcome{Unknown: true}, err
	}
	st.Attempts++
	st.Epoch, st.TextEnd = l.Epoch, 0
	if err := f.PutStep(ctx, *st); err != nil {
		return model.Outcome{}, err
	}
	// Readers void the text the earlier run of this step produced.
	_, err := f.Append(ctx, cur.ID, key, event(model.EventStepRetried, map[string]any{"attempt": st.Attempts}))
	return model.Outcome{Run: st.Attempts}, err
}

func (t *Turns) beginAsk(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, ask *model.Ask) (model.Outcome, error) {
	if st == nil {
		s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindAsk, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
		if err := f.PutStep(ctx, s); err != nil {
			return model.Outcome{}, err
		}
		q := event(model.EventQuestion, map[string]any{"key": key, "question": ask.Question})
		if _, err := f.Append(ctx, cur.ID, key, q); err != nil {
			return model.Outcome{}, err
		}
		if !cur.CanPark {
			return t.waitForAnswer(ctx, f, cur, &s)
		}
		return t.park(ctx, f, cur, "ask", key)
	}
	answer, ok, err := f.TakeAnswer(ctx, cur.ID, key)
	if err != nil {
		return model.Outcome{}, err
	}
	if !ok && cur.CanPark {
		return t.park(ctx, f, cur, "ask", key)
	}
	if !ok {
		return t.waitForAnswer(ctx, f, cur, st)
	}
	st.State, st.Value = model.StepDone, answer
	if err := f.PutStep(ctx, *st); err != nil {
		return model.Outcome{}, err
	}
	a := event(model.EventAnswer, map[string]any{"key": key, "answer": answer})
	if _, err := f.Append(ctx, cur.ID, key, a); err != nil {
		return model.Outcome{}, err
	}
	return model.Outcome{Done: st}, nil
}

// waitForAnswer keeps the runner of a turn that can't park waiting for an answer,
// up to a limit that counts from when the question was first asked.
func (t *Turns) waitForAnswer(ctx context.Context, f store.Fenced, cur model.Turn, st *model.Step) (model.Outcome, error) {
	waited, err := f.StepAge(ctx, cur.ID, st.Key)
	if err != nil {
		return model.Outcome{}, err
	}
	if waited < t.o.AskLimit {
		return model.Outcome{Wait: t.o.WaitRetry}, nil
	}
	st.State, st.Error = model.StepFailed, fmt.Sprintf("nobody answered within the limit of %s", t.o.AskLimit)
	if err := f.PutStep(ctx, *st); err != nil {
		return model.Outcome{}, err
	}
	// Whoever shows the question learns from this that it is no longer open.
	ev := event(model.EventExpired, map[string]any{"key": st.Key, "error": st.Error})
	if _, err := f.Append(ctx, cur.ID, st.Key, ev); err != nil {
		return model.Outcome{}, err
	}
	return model.Outcome{Done: st}, nil
}

// beginSteer takes the steer input that is there now. A rerun gets the same
// messages from the journal.
func (t *Turns) beginSteer(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string) (model.Outcome, error) {
	input, err := f.TakeSteer(ctx, cur.ID)
	if err != nil {
		return model.Outcome{}, err
	}
	s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindSteer, State: model.StepDone, Attempts: 1, Epoch: l.Epoch}
	if s.Value, err = json.Marshal(list(input)); err != nil {
		return model.Outcome{}, err
	}
	if err := f.PutStep(ctx, s); err != nil {
		return model.Outcome{}, err
	}
	if len(input) > 0 {
		ev := event(model.EventTurnSteered, map[string]any{"key": key, "input": input})
		if _, err := f.Append(ctx, cur.ID, key, ev); err != nil {
			return model.Outcome{}, err
		}
	}
	return model.Outcome{Done: &s}, nil
}

// beginSpawn starts a child. If a limit is reached, it stores that as the outcome
// of the step, and refused says so: a rerun must not get a child where this run
// got none, however many have finished by then. submit is the first span of the child's
// turn, which is to be ended after the commit.
func (t *Turns) beginSpawn(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, sp *model.Spawn, spawnable func(string) bool) (out model.Outcome, submit telemetry.Span, of telemetry.Attrs, refused, err error) {
	// The checks are model's. The words of both refusals are older than those there,
	// and callers know them.
	if model.CheckAgent(sp.Runtime, sp.Bot) != nil {
		return model.Outcome{}, submit, of, nil, fmt.Errorf("%w: spawn %q needs a runtime or a bot, and not both", model.ErrInvalid, key)
	}
	if k, long := model.LongRef(sp.Refs); long {
		return model.Outcome{}, submit, of, nil, fmt.Errorf("%w: ref %q is %d bytes; the limit is %d", model.ErrInvalid, k, len(sp.Refs[k]), model.MaxRefBytes)
	}
	liveChildren, liveThreads, err := f.TreeSize(ctx)
	if err != nil {
		return model.Outcome{}, submit, of, nil, err
	}
	if over := tree.CheckSpawn(t.o.Tree, f.Thread().Depth, liveChildren, liveThreads); over != nil {
		s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindSpawn, State: model.StepFailed, Attempts: 1, Epoch: l.Epoch, Error: over.Error()}
		return model.Outcome{}, submit, of, overLimit(s.Error), f.PutStep(ctx, s)
	}
	// The call can say in which span of the runner's it was made. If it doesn't, the
	// child's trace leads to the turn as a whole. Without a Tracer here, the child
	// goes on in the parent's trace, because nobody can make the link.
	from := ctx
	if telemetry.Stored(ctx) == "" {
		from = telemetry.Resume(ctx, cur.Trace)
	}
	from, submit = t.o.Tracer.SubmitChild(from, telemetry.Attrs{Origin: telemetry.OriginChild})
	child, err := f.Spawn(ctx, store.NewChild{Turn: cur.ID, Key: key, Runtime: sp.Runtime, Bot: sp.Bot, Input: sp.Input, Refs: sp.Refs,
		Trace: telemetry.Stored(from)})
	if err != nil {
		return model.Outcome{}, submit, of, nil, err
	}
	of = telemetry.Attrs{Thread: child.ID, Tenant: child.Scope.Tenant(), Runtime: child.Runtime}
	// Only now is the runtime of a bot known. The error undoes the child.
	if spawnable != nil && !spawnable(child.Runtime) {
		return model.Outcome{}, submit, of, nil, &NotSpawnable{Key: key, Runtime: sp.Runtime, Bot: sp.Bot, On: child.Runtime, Trace: cur.Trace}
	}
	value, _ := json.Marshal(map[string]string{"thread_id": child.ID})
	s := model.Step{TurnID: cur.ID, Key: key, Kind: model.KindSpawn, State: model.StepDone, Attempts: 1, Epoch: l.Epoch, Value: value}
	if err := f.PutStep(ctx, s); err != nil {
		return model.Outcome{}, submit, of, nil, err
	}
	ev := event(model.EventChildSpawned, map[string]any{"key": key, "thread_id": child.ID})
	if _, err := f.Append(ctx, cur.ID, key, ev); err != nil {
		return model.Outcome{}, submit, of, nil, err
	}
	return model.Outcome{Done: &s}, submit, of, nil, nil
}

// overLimit is the refusal of a spawn from what its step has stored.
func overLimit(stored string) error {
	return fmt.Errorf("%w: %s", model.ErrLimit, strings.TrimPrefix(stored, model.ErrLimit.Error()+": "))
}

// NotSpawnable refuses a child on a runtime that the caller of Begin may not use.
// Its text can end up in the thread's log, for everyone who reads the thread. So
// it names what the turn asked for, and neither a bot's runtime nor what the
// operator can do.
type NotSpawnable struct {
	Key          string
	Runtime, Bot string // as the turn asked
	On           string // the runtime of the child, also for a bot
	Trace        string // that of the turn that asked, for the log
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

func (t *Turns) beginJoin(ctx context.Context, f store.Fenced, l model.Lease, cur model.Turn, key string, st *model.Step, j *model.Join) (model.Outcome, error) {
	if !cur.CanPark {
		return model.Outcome{}, &model.FixError{
			Err: fmt.Errorf("%w: join %q needs a runtime that can park", model.ErrInvalid, key),
			Fix: "this runtime can't park; child results arrive as a new turn"}
	}
	if len(j.Threads) == 0 {
		return model.Outcome{}, fmt.Errorf("%w: join %q names no threads", model.ErrInvalid, key)
	}
	results, err := f.Children(ctx, j.Threads)
	if err != nil {
		return model.Outcome{}, err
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
			return model.Outcome{}, err
		}
		return t.park(ctx, f, cur, "join", key)
	}
	st.State = model.StepDone
	st.Value, _ = json.Marshal(results)
	if err := f.PutStep(ctx, *st); err != nil {
		return model.Outcome{}, err
	}
	if _, err := f.Append(ctx, cur.ID, key, event(model.EventChildrenJoined, map[string]any{"results": results})); err != nil {
		return model.Outcome{}, err
	}
	return model.Outcome{Done: st}, nil
}

// park stops a turn at a question or a join. The turn is parked and the
// thread released, so nothing is held while it waits.
func (t *Turns) park(ctx context.Context, f store.Fenced, cur model.Turn, on, key string) (model.Outcome, error) {
	if err := f.ParkTurn(ctx, cur.ID); err != nil {
		return model.Outcome{}, err
	}
	if _, err := f.Append(ctx, cur.ID, key, event(model.EventTurnParked, map[string]any{"on": on, "key": key})); err != nil {
		return model.Outcome{}, err
	}
	// A cancel that came in while the turn ran, of this turn or of one behind
	// it, must not sleep with it. Release keeps the thread ready for that, so
	// the next claim ends what was cancelled.
	return model.Outcome{Parked: true}, f.Release(ctx, false)
}

// Commit stores a step's outcome with its events, refs and outbox jobs. A
// repeat for a finished step changes nothing.
func (t *Turns) Commit(ctx context.Context, l model.Lease, turnID, key string, value json.RawMessage, failure *string, events []model.NewEvent, refs map[string]string, jobs []model.OutboxJob) (int64, error) {
	if failure == nil && !json.Valid(value) {
		return 0, fmt.Errorf("%w: the result of step %q is not JSON", model.ErrInvalid, key)
	}
	if err := model.CheckEvents(events); err != nil {
		return 0, err
	}
	if err := model.CheckJobs(jobs); err != nil {
		return 0, err
	}
	var last int64
	n := t.notes()
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		f = n.in(f)
		last = f.Thread().LastSeq
		cur, err := f.Turn(ctx, turnID) // first, because Step needs to know whose it is
		if err != nil {
			return err
		}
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
		if !accepted(&cur, l) {
			return notRunning(cur)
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
	if err == nil {
		n.committed(ctx)
	}
	return last, err
}

// SaveRefs stores refs outside a step. With release, it gives the thread up
// in the same transaction. The thread stays ready if it has a turn to run,
// and one that is still running is then a turn that lost its runner.
// unstarted names a turn that the runner was given and never began. Its attempt
// doesn't count, up to maxHandbacks times. If the turn has no step, it is queued
// again, and the log says that the start was undone. With one, from an earlier
// run, it stays running as with GiveUp.
func (t *Turns) SaveRefs(ctx context.Context, l model.Lease, refs map[string]string, release bool, unstarted string) (int64, error) {
	return t.saveRefs(ctx, l, refs, release, unstarted, "")
}

// maxHandbacks is how often a turn is handed back by runners that have to stop before
// each further time counts as an attempt, whether it had begun there or not. A turn can
// be the reason that its runner stops, and without a limit it would go through all
// runners for ever. It leaves room for some deploys during one turn, and MaxAttempts
// comes on top.
const maxHandbacks = 10

// GiveUp stores refs and gives the thread up for a runner that has to stop. stopped
// is the turn that it ran until then. That one goes on like any that lost its runner,
// but its last start doesn't count, up to maxHandbacks times: otherwise a long turn
// would fail after a few restarts of the runners.
func (t *Turns) GiveUp(ctx context.Context, l model.Lease, refs map[string]string, stopped string) (int64, error) {
	return t.saveRefs(ctx, l, refs, true, "", stopped)
}

func (t *Turns) saveRefs(ctx context.Context, l model.Lease, refs map[string]string, release bool, unstarted, stopped string) (int64, error) {
	var last int64
	n := t.notes()
	err := t.st.Fenced(ctx, l, func(f store.Fenced) error {
		f = n.in(f)
		last = f.Thread().LastSeq
		if err := f.SaveRefs(ctx, refs); err != nil || !release {
			return err
		}
		undone, err := f.UnstartTurn(ctx, unstarted, maxHandbacks)
		if err != nil {
			return err
		}
		uncount := stopped
		if undone > 0 {
			if last, err = f.Append(ctx, unstarted, "", event(model.EventTurnRequeued, map[string]any{"attempt": undone})); err != nil {
				return err
			}
		} else if unstarted != "" {
			uncount = unstarted
		}
		if uncount != "" {
			if err := f.UncountTurn(ctx, uncount, maxHandbacks); err != nil {
				return err
			}
		}
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		return f.Release(ctx, head != nil)
	})
	if err == nil {
		n.requeued(ctx, unstarted)
	}
	return last, err
}

// Renew extends leases.
func (t *Turns) Renew(ctx context.Context, leases []model.Lease) ([]model.LeaseState, error) {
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
