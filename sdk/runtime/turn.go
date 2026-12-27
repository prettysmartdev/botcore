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

	telemetry *wire.Telemetry
	span      wire.Span // is in ctx
	// status is what became of the turn here, for the telemetry, and failure why.
	// Only the runner's goroutine uses them.
	status  string
	failure error

	mu        sync.Mutex
	began     map[string]bool // the steps that ran here
	result    any
	hasResult bool
	jobs      []wire.Job
	jobErr    error // the first job that couldn't be encoded
}

func newTurn(h *hold, tel *wire.Telemetry, a wire.Assignment) *turn {
	t := &turn{hold: h, info: a.Turn, log: h.log.With("turn", a.Turn.ID), began: make(map[string]bool), telemetry: tel}
	about := t.about()
	about.Attempt = a.Turn.Attempt
	ctx, span := tel.Turn(h.work, a.Turn.Trace, about)
	t.span = span
	t.ctx, t.cancel = context.WithCancelCause(ctx)
	h.setTurn(a.Turn.ID, t.cancel)
	return t
}

// about is what every span of the turn says.
func (t *turn) about() wire.Attrs {
	return wire.Attrs{Thread: t.hold.lease.Thread, Turn: t.info.ID, TenantID: t.info.TenantID, RuntimeID: t.info.RuntimeID}
}

// finish ends the span of the turn, when nothing more happens with it here. So it
// lasts as long as the turn was on this runner, and not while it is parked.
func (t *turn) finish() {
	t.span.End(t.status, t.failure)
	t.telemetry.TurnEnded(t.info.RuntimeID, t.status)
}

// unconfirmed notes that the turn's end could not be stored, if there is an error.
func (t *turn) unconfirmed(err error) {
	switch {
	case err == nil:
	case errors.Is(err, core.ErrLeaseLost):
		t.status, t.failure = wire.StatusLost, core.ErrLeaseLost
	default:
		t.status, t.failure = wire.StatusUnknown, err
	}
}

// conclude decides how to end a turn whose RunTurn returned err. It returns nil
// if botcore should hear nothing.
func (t *turn) conclude(err error) *wire.End {
	stopped := t.ctx.Err() != nil
	cause := context.Cause(t.ctx)
	// Whatever the turn left running has to stop too.
	defer t.cancel(errTurnOver)

	end := &wire.End{Turn: t.info.ID}
	t.failure = err
	switch {
	case errors.Is(cause, core.ErrParked), errors.Is(err, core.ErrParked):
		t.log.Debug("turn parked")
		t.hold.handedBack()
		t.status = wire.StatusParked
		return nil
	case t.hold.owned.Err() != nil, errors.Is(err, core.ErrLeaseLost):
		t.log.Warn("lease lost, dropping the turn")
		t.hold.lose(core.ErrLeaseLost)
		t.status, t.failure = wire.StatusLost, core.ErrLeaseLost
		return nil
	case err == nil:
		t.mu.Lock()
		result, hasResult := t.result, t.hasResult
		t.mu.Unlock()
		end.Status, t.status = wire.TurnDone, wire.StatusDone
		if hasResult {
			end.Result, err = encode(t.log, result)
		}
		// Only now: the methods of the result can call Send too.
		t.mu.Lock()
		jobs, jobErr := t.jobs, t.jobErr
		t.mu.Unlock()
		if err != nil {
			err = fmt.Errorf("encoding the turn's result: %w", err)
		}
		if err = errors.Join(err, jobErr); err != nil {
			end.Status, end.Result, end.Error = wire.TurnFailed, nil, err.Error()
			t.status, t.failure = wire.StatusFailed, err
			break
		}
		end.Outbox = jobs
	case errors.Is(cause, core.ErrCancelled):
		end.Status, t.status = wire.TurnCancelled, wire.StatusCancelled
	case stopped:
		t.log.Info("runner is stopping, leaving the turn to another one")
		t.status = wire.StatusStopped
		return nil
	default:
		end.Status, end.Error = wire.TurnFailed, wire.StoredText(err)
		t.status = wire.StatusFailed
	}
	if end.Status == wire.TurnFailed {
		if why := t.noFailure(); why != "" {
			t.log.Warn("dropping the turn, so that it runs again: "+why, "error", err)
			t.dropped = true
			t.status, t.failure = wire.StatusLost, core.ErrLeaseLost // for the telemetry it didn't fail either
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

// Logger is where the runner logs what concerns the turn. It isn't part of Turn. The
// adapters of the SDK look for it.
func (t *turn) Logger() *slog.Logger { return t.log }

func (t *turn) ID() core.TurnID { return t.info.ID }

func (t *turn) Input() []core.Message { return append([]core.Message(nil), t.info.Input...) }

func (t *turn) SetResult(v any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.result, t.hasResult = v, true
}

func (t *turn) Send(queue, kind string, data any) {
	j, err := newJob(t.log, queue, kind, data)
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
// is usually the turn's own, but it doesn't have to be. A span of the turn is in it
// either way: the runtime's own if it has begun one, or else the turn's.
func (t *turn) bind(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(wire.Within(ctx, t.ctx))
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
	cause := guard(t.log, func() error { return context.Cause(ctx) })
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
	var o wire.Outcome
	returned := false
	err := guard(t.log, func() (err error) {
		o, err = t.hold.calls.BeginStep(ctx, b)
		returned = true
		return err
	})
	if !returned && ctx.Err() != nil {
		// The cause that the runtime ended ctx with panicked when the call read it. The
		// runtime gets it back.
		return wire.Outcome{}, context.Cause(ctx)
	}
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

// fate is what became of a step that ran under ctx, from its error.
func (t *turn) fate(ctx context.Context, ended error) string {
	// It can be the cause that the runtime ended its context with, which can break when
	// it is read.
	err := guard(t.log, func() error { return ended })
	cause := context.Cause(t.ctx)
	switch {
	case err == nil:
		return wire.StatusDone
	case errors.Is(err, core.ErrParked), errors.Is(cause, core.ErrParked):
		return wire.StatusParked
	case errors.Is(err, core.ErrLeaseLost), t.hold.owned.Err() != nil:
		return wire.StatusLost
	case errors.Is(err, core.ErrOutcomeUnknown):
		return wire.StatusUnknown
	case errors.Is(cause, core.ErrCancelled):
		return wire.StatusCancelled
	case cause != nil:
		return wire.StatusStopped
	case wire.Aborted(ctx, ended): // by the runtime, which goes on without it
		return wire.StatusCancelled
	}
	return wire.StatusFailed
}

// await begins a step whose work botcore does, and asks again for as long as
// botcore says to wait. name is that of its span.
func (t *turn) await(ctx context.Context, name string, b wire.Begin) (json.RawMessage, error) {
	ctx, done := t.bind(ctx)
	defer done()
	ctx, span := t.telemetry.Step(ctx, name, t.about())
	status, failure := wire.StatusFailed, error(nil) // what it is if something panics
	defer func() { span.End(status, failure) }()
	value, err := t.ask(ctx, b)
	status, failure = t.fate(ctx, err), err
	return value, err
}

// ask is await under its span, which is in ctx.
func (t *turn) ask(ctx context.Context, b wire.Begin) (json.RawMessage, error) {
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
	data, err := t.await(ctx, wire.SpanAsk, wire.Begin{Key: key, Ask: question})
	return Answer{Data: data}, err
}

func (t *turn) Steer(ctx context.Context, key string) ([]core.Message, error) {
	data, err := t.await(ctx, wire.SpanSteer, wire.Begin{Key: key, Steer: true})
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
	data, err := t.await(ctx, wire.SpanSpawn, wire.Begin{Key: key, Spawn: &wire.Spawn{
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
	data, err := t.await(ctx, wire.SpanJoin, wire.Begin{Key: joinKey(ids), Join: ids})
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
	about := t.about()
	about.Effect = wire.Effect(e).String()
	ctx, span := t.telemetry.Step(ctx, wire.SpanStep, about)
	status, failure := wire.StatusFailed, error(nil) // what it is if fn panics
	defer func() { span.End(status, failure) }()
	value, replayed, err := t.runStep(ctx, span, key, e, fn)
	if status, failure = t.fate(ctx, err), err; replayed && err == nil {
		status = wire.StatusReplayed
	}
	return value, err
}

// runStep runs a step under its span, which is in ctx. replayed says that botcore
// answered for it, so that nothing ran.
func (t *turn) runStep(ctx context.Context, span wire.Span, key string, e Effect, fn StepFunc) (value json.RawMessage, replayed bool, err error) {
	// Only here it is known whether this is a second run of the step or the
	// answer to the first call got lost.
	o, err := t.begin(ctx, wire.Begin{Key: key, Effect: wire.Effect(e), Rerun: t.hasBegun(key)}, false)
	if err != nil {
		return nil, false, err
	}
	if o.Decision != wire.Run {
		value, err = t.settle(key, o)
		return value, true, err
	}
	if again := t.setBegun(key); again && e == Once {
		return nil, true, outcomeUnknown(key)
	}
	span.Set(wire.Attrs{Attempt: o.Attempt})
	value, err = t.work(ctx, &Step{turn: t, key: key, attempt: o.Attempt, once: e == Once, span: span}, fn)
	return value, false, err
}

// work does the work of a step, and stores what came of it.
func (t *turn) work(ctx context.Context, s *Step, fn StepFunc) (json.RawMessage, error) {
	key := s.key
	defer s.stop() // also when fn panics
	v, err := fn(ctx, s)
	s.stop()
	if err != nil {
		// The guard is for the methods of the error. A panic of fn itself goes on to
		// whoever called Step.
		return nil, t.stepFailed(s, guard(t.log, func() error { return err }))
	}

	// From here on the work is done, so it is stored even if the turn was
	// cancelled or the runner began to stop meanwhile. A Once step is stored as failed
	// only if what came of it can never be stored, so that a rerun hears that. Whatever
	// passes is waited for, and what this run is told is what every rerun hears.
	value, err := s.encode(v)
	if err != nil {
		if !s.once {
			return nil, err
		}
		return nil, t.notStored(s, true, err)
	}
	if err := s.flushLast(); err != nil {
		switch {
		case s.once && errors.Is(err, core.ErrInvalid):
			// botcore said no, so asking again won't help.
			return nil, t.notStored(s, false, refused(err))
		case s.once && (errors.Is(err, core.ErrInternal) || errors.Is(err, errTextLate)):
			// botcore can't store this text, or not in time. The result counts for more:
			// without it, nobody would know that the work was done.
			t.log.Error("a step is stored without the last of its text", "step", key, "error", err)
		default:
			return nil, t.unstored(s, fmt.Errorf("storing the text of step %q: %w", key, err))
		}
	}
	if err := t.commit(s, wire.Result{Value: value}); err != nil {
		if s.once && errors.Is(err, core.ErrInvalid) {
			return nil, t.notStored(s, false, refused(err))
		}
		return nil, t.unstored(s, fmt.Errorf("storing the result of step %q: %w", key, err))
	}
	return value, nil
}

// unstored is the error of a step whose work is done and whose outcome isn't known to be
// stored. For a Once step it says what a rerun hears: that the outcome is unknown. If the
// turn is over for this runner, the error says that instead.
func (t *turn) unstored(s *Step, err error) error {
	if !s.once || errors.Is(err, core.ErrLeaseLost) || errors.Is(err, core.ErrParked) || t.hold.owned.Err() != nil {
		return err
	}
	return fmt.Errorf("%w: %w", &core.Error{
		Code:    core.CodeOutcomeUnknown,
		Message: fmt.Sprintf("the outcome of step %q could not be stored, so it is unknown", s.key),
	}, err)
}

// refused is the failure of a step of which botcore refuses what came of it.
func refused(err error) error {
	return fmt.Errorf("the work was done, but what came of it can't be stored: %w", err)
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

func (t *turn) stepFailed(s *Step, err error) error {
	if t.ctx.Err() != nil {
		// The work was probably cut short. Whether it took effect isn't known,
		// so nothing is stored that says it failed.
		if errors.Is(err, context.Canceled) {
			return context.Cause(t.ctx)
		}
		return err
	}
	if !s.once {
		return err
	}
	if t.lapsed() {
		// It was cut short too, in its own way. A rerun hears the same.
		return &core.Error{
			Code:    core.CodeOutcomeUnknown,
			Message: fmt.Sprintf("step %q broke after its runner had stood still, so its outcome is unknown: %v", s.key, err),
		}
	}
	return t.storeFailure(s, true, err)
}

// notStored stores the failure of a Once step whose work was done, because what came of
// it can't be stored. withText is as for storeFailure.
func (t *turn) notStored(s *Step, withText bool, err error) error {
	if t.lapsed() {
		// No failure is stored then. A rerun hears no more than that nobody knows.
		return &core.Error{
			Code:    core.CodeOutcomeUnknown,
			Message: fmt.Sprintf("the work of step %q was done, but its runner had stood still and could not store the outcome: %v", s.key, err),
		}
	}
	return t.storeFailure(s, withText, err)
}

// storeFailure stores that a Once step failed, so that every rerun gets the
// same error, and returns that error. withText stores the rest of its text first.
func (t *turn) storeFailure(s *Step, withText bool, err error) error {
	if withText {
		if ferr := s.flushLast(); ferr != nil {
			t.log.Warn("storing the text of a failed step failed", "step", s.key, "error", ferr)
		}
	}
	message := wire.StoredText(err) // as every rerun gets it
	if wire.IsTransport(err) {
		// Nobody else gets the error itself, with the address that was tried. The guard is
		// for its methods, which the logger calls: the failure has to be stored anyway.
		_ = guard(t.log, func() error {
			t.log.Warn("a step failed because botcore couldn't be reached", "step", s.key, "error", err)
			return nil
		})
	}
	cerr := t.commit(s, wire.Result{Failed: true, Error: message})
	if short := wire.ShortError(message); errors.Is(cerr, core.ErrInvalid) && short != message {
		message = short
		cerr = t.commit(s, wire.Result{Failed: true, Error: message})
	}
	if cerr != nil {
		return t.unstored(s, fmt.Errorf("step %q failed (%s), and storing that failed: %w", s.key, message, cerr))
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
	return t.check(t.hold.calls.CommitStep(s.span.In(t.hold.owned), c, s.once))
}
