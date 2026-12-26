package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// historyPage is how many events History asks for at a time. 0 leaves it to
// botcore.
const historyPage = 0

// errTurnOver ends the context of a turn that has returned.
var errTurnOver = errors.New("the turn is over")

// turn implements Turn. Every call it makes carries the thread's lease.
type turn struct {
	hold *hold
	info wire.TurnInfo
	log  *slog.Logger
	// ctx ends when the turn has to stop. Its cause says why.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// unanswered is set when a call gave up, and nobody knows whether botcore did
	// what it asked for.
	unanswered atomic.Bool
	dropped    bool // conclude has decided that the turn has to run again

	mu        sync.Mutex
	began     map[string]bool // the steps that ran here
	result    any
	hasResult bool
	jobs      []wire.Job
	jobErr    error // the first job that couldn't be encoded
}

func newTurn(h *hold, info wire.TurnInfo) *turn {
	t := &turn{hold: h, info: info, log: h.log.With("turn", info.ID), began: make(map[string]bool)}
	t.ctx, t.cancel = context.WithCancelCause(h.work)
	h.setTurn(info.ID, t.cancel)
	return t
}

// conclude decides how to end a turn whose RunTurn returned err. It returns nil
// if botcore should hear nothing.
func (t *turn) conclude(err error) *wire.End {
	stopped := t.ctx.Err() != nil
	cause := context.Cause(t.ctx)
	// Whatever the turn left running has to stop too.
	defer t.cancel(errTurnOver)

	end := &wire.End{Turn: t.info.ID}
	switch {
	case errors.Is(cause, core.ErrParked), errors.Is(err, core.ErrParked):
		t.log.Debug("turn parked")
		t.hold.handedBack()
		return nil
	case t.hold.owned.Err() != nil, errors.Is(err, core.ErrLeaseLost):
		t.log.Warn("lease lost, dropping the turn")
		t.hold.lose(core.ErrLeaseLost)
		return nil
	case err == nil:
		t.mu.Lock()
		defer t.mu.Unlock()
		end.Status = wire.TurnDone
		if t.hasResult {
			end.Result, err = json.Marshal(t.result)
		}
		if err != nil {
			err = fmt.Errorf("encoding the turn's result: %w", err)
		}
		if err = errors.Join(err, t.jobErr); err != nil {
			end.Status, end.Result, end.Error = wire.TurnFailed, nil, err.Error()
			break
		}
		end.Outbox = t.jobs
	case errors.Is(cause, core.ErrCancelled):
		end.Status = wire.TurnCancelled
	case stopped:
		t.log.Info("runner is stopping, leaving the turn to another one")
		return nil
	default:
		end.Status, end.Error = wire.TurnFailed, wire.StoredText(err)
	}
	if end.Status == wire.TurnFailed {
		if why := t.noFailure(); why != "" {
			t.log.Warn("dropping the turn, so that it runs again: "+why, "error", err)
			t.dropped = true
			return nil
		}
		t.log.Warn("turn failed", "error", err)
	}
	return end
}

// noFailure says why a failure of the turn may only show that this runner was cut
// off or stood still, whatever error the runtime has made of that. Then it mustn't be
// stored, as that is for good. Without a reason it is empty.
//
// A turn that can't be replayed would only fail later, with less of a reason. So its
// failure is stored.
func (t *turn) noFailure() string {
	switch {
	case !t.hold.runtime.Replay:
		return ""
	case t.lapsed():
		return "the lease was not renewed in time"
	case t.unanswered.Load():
		return "botcore gave no answer to one of its calls"
	default:
		return ""
	}
}

// lapsed reports whether what breaks in the turn now may have broken because the runner
// stood still, and the turn can run again.
func (t *turn) lapsed() bool { return t.hold.runtime.Replay && t.hold.lapsed() }

func (t *turn) ID() core.TurnID { return t.info.ID }

func (t *turn) Input() []core.Message { return append([]core.Message(nil), t.info.Input...) }

func (t *turn) SetResult(v any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.result, t.hasResult = v, true
}

func (t *turn) Send(queue, kind string, data any) {
	j, err := newJob(queue, kind, data)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		if t.jobErr == nil {
			t.jobErr = err
		}
		return
	}
	t.jobs = append(t.jobs, j)
}

func (t *turn) History(ctx context.Context, after int64) iter.Seq2[core.Event, error] {
	return func(yield func(core.Event, error) bool) {
		ctx, done := t.bind(ctx)
		defer done()
		for after := after; ; {
			if ctx.Err() != nil {
				yield(core.Event{}, context.Cause(ctx))
				return
			}
			events, last, err := t.hold.calls.ListEvents(ctx, t.hold.lease.Thread, after, historyPage)
			if err := t.check(err); err != nil {
				t.limited(ctx, err)
				yield(core.Event{}, err)
				return
			}
			for _, e := range events {
				if !yield(e, nil) {
					return
				}
				after = e.Seq
			}
			if len(events) == 0 || after >= last {
				return
			}
		}
	}
}

// bind returns a context that ends with ctx, or when the turn has to stop. ctx
// is usually the turn's own, but it doesn't have to be.
func (t *turn) bind(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	undo := context.AfterFunc(t.ctx, func() { cancel(context.Cause(t.ctx)) })
	if t.ctx.Err() != nil {
		// AfterFunc runs on its own goroutine, which may be too late.
		cancel(context.Cause(t.ctx))
	}
	return ctx, func() {
		undo()
		cancel(nil)
	}
}

// check passes on the error of a call and acts on those that end the turn.
func (t *turn) check(err error) error {
	switch {
	case errors.Is(err, core.ErrLeaseLost):
		t.hold.lose(core.ErrLeaseLost)
	case errors.Is(err, core.ErrParked):
		t.hold.park()
	case wire.IsPassing(err):
		t.unanswered.Store(true)
	}
	return err
}

// limited notes that a time limit of the runtime's own ended a call before botcore
// answered. That is no answer either. A cancel is something else, unless it passes on
// that a time limit has ended: the runtime wanted the call no more. ctx is the call's,
// and err what it returned. If ctx was over before that, there was no call.
func (t *turn) limited(ctx context.Context, err error) {
	cause := context.Cause(ctx)
	late := errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(cause, context.DeadlineExceeded)
	if late && t.ctx.Err() == nil && errors.Is(err, cause) {
		t.unanswered.Store(true)
	}
}

// begin tells botcore that a step begins. again says that botcore has answered the same
// before, with nothing but to wait.
func (t *turn) begin(ctx context.Context, b wire.Begin, again bool) (wire.Outcome, error) {
	if ctx.Err() != nil {
		return wire.Outcome{}, context.Cause(ctx)
	}
	b.Turn = t.info.ID
	o, err := t.hold.calls.BeginStep(ctx, b)
	if err != nil && !again {
		t.limited(ctx, err)
	}
	return o, t.check(err)
}

// settle turns an outcome that needs no work by the runner into a result.
func (t *turn) settle(key string, o wire.Outcome) (json.RawMessage, error) {
	switch o.Decision {
	case wire.Done:
		if o.Result.Failed {
			return nil, &StepError{Key: key, Message: o.Result.Error}
		}
		return o.Result.Value, nil
	case wire.Unknown:
		return nil, outcomeUnknown(key)
	case wire.Parked:
		return nil, t.check(core.ErrParked)
	default:
		return nil, &core.Error{
			Code:    core.CodeInternal,
			Message: fmt.Sprintf("botcore gave an answer for step %q that this SDK can't handle", key),
			Fix:     "update the SDK",
		}
	}
}

func outcomeUnknown(key string) error {
	return &core.Error{
		Code:    core.CodeOutcomeUnknown,
		Message: fmt.Sprintf("step %q began earlier and never reported back, so its outcome is unknown", key),
	}
}

// await begins a step whose work botcore does, and asks again for as long as
// botcore says to wait.
func (t *turn) await(ctx context.Context, b wire.Begin) (json.RawMessage, error) {
	ctx, done := t.bind(ctx)
	defer done()
	for again := false; ; again = true {
		o, err := t.begin(ctx, b, again)
		if err != nil {
			return nil, err
		}
		if o.Decision != wire.Wait {
			return t.settle(b.Key, o)
		}
		wait := o.RetryAfter
		if wait <= 0 {
			wait = time.Second
		}
		if err := wire.Sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

func (t *turn) Ask(ctx context.Context, key string, q Question) (Answer, error) {
	question, err := json.Marshal(q)
	if err != nil {
		return Answer{}, fmt.Errorf("encoding question %q: %w", key, err)
	}
	data, err := t.await(ctx, wire.Begin{Key: key, Ask: question})
	return Answer{Data: data}, err
}

func (t *turn) Steer(ctx context.Context, key string) ([]core.Message, error) {
	data, err := t.await(ctx, wire.Begin{Key: key, Steer: true})
	if err != nil || len(data) == 0 {
		return nil, err
	}
	var in []core.Message
	if err := json.Unmarshal(data, &in); err != nil {
		return nil, fmt.Errorf("reading the result of steer %q: %w", key, err)
	}
	return in, nil
}

func (t *turn) Spawn(ctx context.Context, key string, c Child) (core.ThreadID, error) {
	data, err := t.await(ctx, wire.Begin{Key: key, Spawn: &wire.Spawn{
		Runtime: c.Runtime,
		Bot:     c.Bot,
		Input:   []core.Message{{Role: "user", Text: c.Input}},
		Refs:    c.Refs,
	}})
	if err != nil {
		return "", err
	}
	var v struct {
		ThreadID core.ThreadID `json:"thread_id"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return "", fmt.Errorf("reading the result of spawn %q: %w", key, err)
	}
	return v.ThreadID, nil
}

func (t *turn) Join(ctx context.Context, ids ...core.ThreadID) ([]ChildResult, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	data, err := t.await(ctx, wire.Begin{Key: joinKey(ids), Join: ids})
	if err != nil {
		return nil, err
	}
	var children []struct {
		ThreadID core.ThreadID   `json:"thread_id"`
		Status   string          `json:"status"`
		Result   json.RawMessage `json:"result"`
		Error    string          `json:"error"`
	}
	if err := json.Unmarshal(data, &children); err != nil {
		return nil, fmt.Errorf("reading the result of a join: %w", err)
	}
	out := make([]ChildResult, 0, len(children))
	for _, c := range children {
		r := ChildResult{Thread: c.ThreadID, Result: c.Result}
		switch c.Status {
		case "done":
		case "cancelled":
			r.Err = fmt.Errorf("child thread %s: %w", c.ThreadID, core.ErrCancelled)
		default:
			r.Err = fmt.Errorf("child thread %s %s: %s", c.ThreadID, c.Status, c.Error)
		}
		out = append(out, r)
	}
	return out, nil
}

// joinKey gives the same threads in the same order the same key on every run.
func joinKey(ids []core.ThreadID) string {
	var b strings.Builder
	for _, id := range ids {
		b.WriteString(string(id))
		b.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "join/" + hex.EncodeToString(sum[:8])
}

func (t *turn) Step(ctx context.Context, key string, e Effect, fn StepFunc) (json.RawMessage, error) {
	ctx, done := t.bind(ctx)
	defer done()
	// Only here it is known whether this is a second run of the step or the
	// answer to the first call got lost.
	o, err := t.begin(ctx, wire.Begin{Key: key, Effect: wire.Effect(e), Rerun: t.hasBegun(key)}, false)
	if err != nil {
		return nil, err
	}
	if o.Decision != wire.Run {
		return t.settle(key, o)
	}
	if again := t.setBegun(key); again && e == Once {
		return nil, outcomeUnknown(key)
	}

	s := &Step{turn: t, key: key, attempt: o.Attempt}
	defer s.stop() // also when fn panics
	v, err := fn(ctx, s)
	s.stop()
	var value json.RawMessage
	if err == nil {
		value, err = s.encode(v)
	}
	if err != nil {
		return nil, t.stepFailed(s, e, err)
	}

	// From here on the work is done, so it is stored even if the turn was
	// cancelled or the runner began to stop meanwhile.
	flushed := s.flush(t.hold.owned, true)
	if flushed != nil && (e != Once || errors.Is(flushed, core.ErrLeaseLost)) {
		return nil, fmt.Errorf("storing the text of step %q: %w", key, flushed)
	}
	if err := t.commit(s, wire.Result{Value: value}); err != nil {
		if e == Once && errors.Is(err, core.ErrInvalid) {
			// botcore said no, so asking again won't help. A rerun has to
			// hear that the work was done, not that nobody knows.
			return nil, t.storeFailure(s, fmt.Errorf("the work was done, but what came of it can't be stored: %w", err))
		}
		return nil, fmt.Errorf("storing the result of step %q: %w", key, err)
	}
	if flushed != nil {
		return nil, fmt.Errorf("storing the text of step %q: %w", key, flushed)
	}
	return value, nil
}

// hasBegun reports whether this turn has run the step before, here.
func (t *turn) hasBegun(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.began[key]
}

func (t *turn) setBegun(key string) (again bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	again = t.began[key]
	t.began[key] = true
	return again
}

func (t *turn) stepFailed(s *Step, e Effect, err error) error {
	if t.ctx.Err() != nil {
		// The work was probably cut short. Whether it took effect isn't known,
		// so nothing is stored that says it failed.
		if errors.Is(err, context.Canceled) {
			return context.Cause(t.ctx)
		}
		return err
	}
	if e != Once {
		return err
	}
	if t.lapsed() {
		// It was cut short too, in its own way. A rerun hears the same.
		return &core.Error{
			Code:    core.CodeOutcomeUnknown,
			Message: fmt.Sprintf("step %q broke after its runner had stood still, so its outcome is unknown: %v", s.key, err),
		}
	}
	if ferr := s.flush(t.hold.owned, true); ferr != nil {
		t.log.Warn("storing the text of a failed step failed", "step", s.key, "error", ferr)
	}
	return t.storeFailure(s, err)
}

// storeFailure stores that a Once step failed, so that every rerun gets the
// same error, and returns that error.
func (t *turn) storeFailure(s *Step, err error) error {
	message := wire.StoredText(err) // as every rerun gets it
	cerr := t.commit(s, wire.Result{Failed: true, Error: message})
	if short := wire.ShortError(message); errors.Is(cerr, core.ErrInvalid) && short != message {
		message = short
		cerr = t.commit(s, wire.Result{Failed: true, Error: message})
	}
	if cerr != nil {
		return fmt.Errorf("step %q failed (%v), and storing that failed: %w", s.key, err, cerr)
	}
	return &StepError{Key: s.key, Message: message}
}

// commit stores a finished step. The events, refs and jobs of a failed one
// are left out: they describe work that did not come to its end.
func (t *turn) commit(s *Step, r wire.Result) error {
	c := wire.Commit{Turn: t.info.ID, Key: s.key, Result: r}
	if !r.Failed {
		c.Events, c.Refs, c.Outbox = s.events, s.refs, s.jobs
	}
	return t.check(t.hold.calls.CommitStep(t.hold.owned, c))
}
