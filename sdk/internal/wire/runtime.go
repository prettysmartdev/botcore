package wire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// An opening can be stuck on a connection to a vanished service endpoint.
	// Give it the same half-budget as an ordinary app call's first attempt,
	// so an old dial cannot prevent recovery after the service is ready again.
	streamOpenTimeout = clientRetryFor / 2
	// Established streams may be idle much longer. botcore pings or sends
	// checkpoints well within this limit.
	silenceLimit = time.Minute
)

// Hello is what a runner says when it dials in.
type Hello struct {
	RunnerID string
	Runtimes []RuntimeInfo
	MaxTurns int
}

// RuntimeInfo describes one runtime a runner can run.
type RuntimeInfo struct {
	Name, Version       string
	Replay, Steer, Park bool
}

// Lease is a runner's ownership of a thread.
type Lease struct {
	Thread   core.ThreadID
	Epoch    int64
	RunnerID string
}

func (r RuntimeInfo) capabilities() *botcorev1.Capabilities {
	return &botcorev1.Capabilities{Replay: r.Replay, Steer: r.Steer, Park: r.Park}
}

func (l Lease) proto() *botcorev1.Lease {
	return &botcorev1.Lease{ThreadId: string(l.Thread), Epoch: l.Epoch, RunnerId: l.RunnerID}
}

// Offer is a turn that a runner may have. It starts when the runner accepts it.
// Until then the thread is the runner's for TTL.
type Offer struct {
	Lease   Lease
	Turn    core.TurnID
	Runtime string
	TTL     time.Duration
}

func fromLease(l *botcorev1.Lease) Lease {
	return Lease{Thread: core.ThreadID(l.GetThreadId()), Epoch: l.GetEpoch(), RunnerID: l.GetRunnerId()}
}

func fromOffer(o *botcorev1.TurnOffer) *Offer {
	if o == nil {
		return nil
	}
	return &Offer{Lease: fromLease(o.GetLease()), Turn: core.TurnID(o.GetTurnId()), Runtime: o.GetRuntime(), TTL: o.GetLeaseTtl().AsDuration()}
}

// Assignment is a turn that the runner has accepted, with its thread. TTL is how
// long the lease lasts from now on.
type Assignment struct {
	Lease  Lease
	TTL    time.Duration
	Thread ThreadInfo
	Turn   TurnInfo
}

// ThreadInfo is what a runner is told about the thread.
type ThreadInfo struct {
	ID      core.ThreadID
	Scope   core.Scope
	Runtime string
	Refs    map[string]Ref
	LastSeq int64
}

// Ref is an opaque value a runtime saved, and the log position it was
// committed at.
type Ref struct {
	Value string
	Seq   int64
}

// TurnInfo is the turn to run.
type TurnInfo struct {
	ID    core.TurnID
	Input []core.Message
	// Attempt is 1, or higher if the runner before was lost. After a park it counts
	// from 1 again.
	Attempt int
	// Trace is the span that all spans of the turn go under. It is the same for each
	// run.
	Trace TraceContext
	// RuntimeID and TenantID stand for the names of the thread's runtime and tenant in
	// the telemetry. They are empty if botcore is older than that.
	RuntimeID, TenantID string
}

// TraceContext names a span as the headers of the W3C do. It is empty if there is
// none.
type TraceContext struct{ Parent, State string }

func fromRefs(in map[string]*botcorev1.Ref) map[string]Ref {
	refs := make(map[string]Ref, len(in))
	for k, r := range in {
		refs[k] = Ref{Value: r.GetValue(), Seq: r.GetSeq()}
	}
	return refs
}

func fromAssignment(a *botcorev1.Assignment) *Assignment {
	if a == nil {
		return nil
	}
	return &Assignment{
		Lease: fromLease(a.GetLease()),
		TTL:   a.GetLeaseTtl().AsDuration(),
		Thread: ThreadInfo{
			ID:      core.ThreadID(a.GetThread().GetId()),
			Scope:   a.GetThread().GetScope(),
			Runtime: a.GetThread().GetRuntime(),
			Refs:    fromRefs(a.GetThread().GetRefs()),
			LastSeq: a.GetThread().GetLastSeq(),
		},
		Turn: TurnInfo{
			ID:    core.TurnID(a.GetTurn().GetId()),
			Input: fromMessages(a.GetTurn().GetInput()),

			Attempt: int(a.GetTurn().GetAttempt()),
			Trace:   TraceContext{Parent: a.GetTurn().GetTrace().GetTraceparent(), State: a.GetTurn().GetTrace().GetTracestate()},

			RuntimeID: a.GetTurn().GetRuntimeId(),
			TenantID:  a.GetTurn().GetTenantId(),
		},
	}
}

// Deletion says that a thread was deleted.
type Deletion struct {
	// ID names the deletion in DeletionDone, and Take this notice of it. One that
	// comes again has another Take.
	ID      int64
	Take    string
	Thread  core.ThreadID
	Runtime string
	Scope   core.Scope
	Refs    map[string]Ref
}

// Notices are called with what arrives on the work stream, one at a time. They
// must not block.
type Notices struct {
	// Opened is called when the first message arrives.
	Opened func()
	Offer  func(Offer)
	Cancel func(core.ThreadID, core.TurnID)
	// Wake says that a turn waits for a thread the runner holds between turns.
	Wake    func(core.ThreadID)
	Deleted func(Deletion)
}

// Work dials in and passes on what botcore sends until the stream breaks or
// ctx ends. It never returns nil.
func (c *Conn) Work(ctx context.Context, h Hello, on Notices) error {
	if c.err != nil {
		return c.err
	}
	req := &botcorev1.WorkRequest{RunnerId: h.RunnerID, MaxTurns: int32(h.MaxTurns)}
	for _, r := range h.Runtimes {
		req.Runtimes = append(req.Runtimes, &botcorev1.RuntimeInfo{
			Name:         r.Name,
			Version:      r.Version,
			Capabilities: r.capabilities(),
		})
	}

	stream, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	silence := time.AfterFunc(streamOpenTimeout, func() {
		stop(&TransportError{Err: errors.New("the work stream went silent")})
	})
	defer silence.Stop()

	s, err := c.runtime.Work(ownCall(stream), req)
	if err != nil {
		return fromConnect(stream, err)
	}
	defer func() {
		// Close waits for the rest of the stream, so end that first.
		stop(nil)
		_ = s.Close()
	}()
	first := true
	for {
		msg, err := s.Receive()
		if err == io.EOF { // the end, and not an error that comes from one
			break
		}
		if err != nil {
			return fromConnect(stream, err)
		}
		silence.Reset(silenceLimit)
		if first {
			first = false
			on.Opened()
		}
		switch m := msg.GetMessage().(type) {
		case *botcorev1.WorkResponse_Offer:
			on.Offer(*fromOffer(m.Offer))
		case *botcorev1.WorkResponse_Cancel:
			on.Cancel(core.ThreadID(m.Cancel.GetThreadId()), core.TurnID(m.Cancel.GetTurnId()))
		case *botcorev1.WorkResponse_Wake:
			on.Wake(core.ThreadID(m.Wake.GetThreadId()))
		case *botcorev1.WorkResponse_Deleted:
			on.Deleted(Deletion{
				ID:      m.Deleted.GetId(),
				Take:    m.Deleted.GetTake(),
				Thread:  core.ThreadID(m.Deleted.GetThreadId()),
				Runtime: m.Deleted.GetRuntime(),
				Scope:   m.Deleted.GetScope(),
				Refs:    fromRefs(m.Deleted.GetRefs()),
			})
		}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return &TransportError{Err: io.EOF}
}

// LeaseState is what a heartbeat says about one lease.
type LeaseState struct {
	Thread core.ThreadID
	Lost   bool
	// NotRenewed says that the lease stands but was not extended.
	NotRenewed bool
	// Cancelled is the running turn, if it was cancelled.
	Cancelled core.TurnID
	// Waiting says that a turn waits for a thread held between turns.
	Waiting bool
}

// Heartbeat renews leases. It keeps trying for about as long as limit.
func (c *Conn) Heartbeat(ctx context.Context, limit time.Duration, runnerID string, leases []Lease) ([]LeaseState, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	req := &botcorev1.HeartbeatRequest{RunnerId: runnerID}
	for _, l := range leases {
		req.Leases = append(req.Leases, l.proto())
	}
	res, err := repeat(ctx, c, limit, c.runtime.Heartbeat, req)
	if err != nil {
		return nil, err
	}
	states := make([]LeaseState, 0, len(res.GetLeases()))
	for _, s := range res.GetLeases() {
		states = append(states, LeaseState{
			Thread:     core.ThreadID(s.GetThreadId()),
			Lost:       s.GetLost(),
			NotRenewed: s.GetNotRenewed(),
			Cancelled:  core.TurnID(s.GetCancelledTurnId()),
			Waiting:    s.GetWaiting(),
		})
	}
	return states, nil
}

// DeletionDone confirms a Deletion. take is that of the last notice, or it
// changes nothing. It is repeated: a second call finds the deletion gone, which
// is what it asks for.
func (c *Conn) DeletionDone(ctx context.Context, runnerID string, id int64, take string) error {
	_, err := repeat(ctx, c, clientRetryFor, c.runtime.DeletionDone, &botcorev1.DeletionDoneRequest{RunnerId: runnerID, Id: id, Take: take})
	return err
}

// Held makes the calls that need a lease, and attaches it to each. All of them
// are safe to repeat under the same lease, so they are. Most stop after as long as
// the lease can last without being renewed.
type Held struct {
	conn  *Conn
	lease Lease
	limit time.Duration
	log   *slog.Logger
}

// Held returns the calls for one lease.
func (c *Conn) Held(l Lease, ttl time.Duration) *Held {
	return &Held{conn: c, lease: l, limit: ttl, log: slog.New(slog.DiscardHandler)}
}

// LogTo has the calls say in log when they have to wait for botcore. Without it, they
// don't. It is called before the first of them.
func (h *Held) LogTo(log *slog.Logger) { h.log = log }

// AcceptTurn starts a turn that was offered under the lease, for the runtime that
// is about to run it, and returns it. It is repeated until botcore answers: once
// the turn has started, a second call returns the same. sent is when the call that
// was answered was sent, which is when the lease of the assignment begins.
//
// Without an assignment, the turn is not to be run any more, for example because
// it was cancelled. If another one waits, that is offered instead.
//
// After an error, nobody knows whether the turn has started.
func (h *Held) AcceptTurn(ctx context.Context, turn core.TurnID, rt RuntimeInfo) (a *Assignment, next *Offer, sent time.Time, err error) {
	res, sent, err := insist(ctx, h, "AcceptTurn", h.conn.runtime.AcceptTurn, &botcorev1.AcceptTurnRequest{
		Lease: h.lease.proto(), TurnId: string(turn), RuntimeVersion: rt.Version, Capabilities: rt.capabilities(),
	})
	if err != nil {
		return nil, nil, sent, err
	}
	return fromAssignment(res.GetAssignment()), fromOffer(res.GetOffer()), sent, nil
}

// Effect says what botcore does with a step on a rerun.
type Effect int

// The effects of the schema. The zero value is none of them, and botcore
// refuses it.
const (
	Pure Effect = iota + 1
	Idempotent
	Once
)

func (e Effect) proto() botcorev1.Effect {
	switch e {
	case Pure:
		return botcorev1.Effect_EFFECT_PURE
	case Idempotent:
		return botcorev1.Effect_EFFECT_IDEMPOTENT
	case Once:
		return botcorev1.Effect_EFFECT_ONCE
	default:
		return botcorev1.Effect_EFFECT_UNSPECIFIED
	}
}

// String is the effect's name, or empty for the zero value.
func (e Effect) String() string { return effects[e.proto()] }

// Begin is the start of a step. If Ask, Spawn, Join and Steer are all unset, it
// is a step whose work the runner does, with the given Effect.
type Begin struct {
	Turn   core.TurnID
	Key    string
	Effect Effect
	Ask    json.RawMessage
	Spawn  *Spawn
	Join   []core.ThreadID
	Steer  bool
	// Rerun says that this runner ran the step before in this turn.
	Rerun bool
}

// Spawn describes the child thread to start. Either Runtime or Bot is set.
type Spawn struct {
	Runtime string
	Bot     string
	Input   []core.Message
	Refs    map[string]string
}

// Decision is what botcore says to do with a step.
type Decision int

// The decisions of the schema. The zero value is one this SDK doesn't know.
const (
	Run Decision = iota + 1
	Done
	Unknown
	Parked
	Wait
)

// Outcome is botcore's answer to Begin.
type Outcome struct {
	Decision Decision
	// Attempt is set for Run.
	Attempt int
	// Result is set for Done.
	Result Result
	// RetryAfter is set for Wait.
	RetryAfter time.Duration
}

// Result is what a finished step stored: a JSON value, or an error message if
// Failed is set.
type Result struct {
	Value  json.RawMessage
	Failed bool
	Error  string
}

// BeginStep records the intent to run a step, or returns its stored result.
func (h *Held) BeginStep(ctx context.Context, b Begin) (Outcome, error) {
	req := &botcorev1.BeginStepRequest{Lease: h.lease.proto(), TurnId: string(b.Turn), Key: b.Key, Rerun: b.Rerun}
	switch {
	case b.Ask != nil:
		req.Step = &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: b.Ask}}
	case b.Spawn != nil:
		req.Step = &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{
			Runtime: b.Spawn.Runtime, Bot: b.Spawn.Bot, Input: toMessages(b.Spawn.Input), Refs: b.Spawn.Refs,
		}}
	case b.Join != nil:
		ids := make([]string, len(b.Join))
		for i, id := range b.Join {
			ids[i] = string(id)
		}
		req.Step = &botcorev1.BeginStepRequest_Join{Join: &botcorev1.JoinSpec{ThreadIds: ids}}
	case b.Steer:
		req.Step = &botcorev1.BeginStepRequest_Steer{Steer: &botcorev1.SteerSpec{}}
	default:
		req.Step = &botcorev1.BeginStepRequest_Effect{Effect: b.Effect.proto()}
	}
	res, err := repeat(ctx, h.conn, h.limit, h.conn.runtime.BeginStep, req)
	if err != nil {
		return Outcome{}, err
	}
	switch o := res.GetOutcome().(type) {
	case *botcorev1.BeginStepResponse_Run:
		return Outcome{Decision: Run, Attempt: int(o.Run.GetAttempt())}, nil
	case *botcorev1.BeginStepResponse_Done:
		if e, ok := o.Done.GetResult().(*botcorev1.StepResult_Error); ok {
			return Outcome{Decision: Done, Result: Result{Failed: true, Error: e.Error.GetMessage()}}, nil
		}
		return Outcome{Decision: Done, Result: Result{Value: rawJSON(o.Done.GetValue())}}, nil
	case *botcorev1.BeginStepResponse_Unknown:
		return Outcome{Decision: Unknown}, nil
	case *botcorev1.BeginStepResponse_Parked:
		return Outcome{Decision: Parked}, nil
	case *botcorev1.BeginStepResponse_Wait:
		return Outcome{Decision: Wait, RetryAfter: o.Wait.GetRetryAfter().AsDuration()}, nil
	default:
		return Outcome{}, nil
	}
}

// Commit is a finished step, stored in one transaction.
type Commit struct {
	Turn   core.TurnID
	Key    string
	Result Result
	Events []NewEvent
	Refs   map[string]string
	Outbox []Job
}

// Job is a job for a queue of the app's own. Data is JSON.
type Job struct {
	Queue, Kind string
	Data        json.RawMessage
}

func outbox(jobs []Job) []*botcorev1.OutboxJob {
	var out []*botcorev1.OutboxJob
	for _, j := range jobs {
		out = append(out, &botcorev1.OutboxJob{Queue: j.Queue, Kind: j.Kind, Data: j.Data})
	}
	return out
}

// NewEvent is an event to append with a step. Data is JSON.
type NewEvent struct {
	Type, ID string
	Data     json.RawMessage
}

// CommitStep stores a step's result, events, refs and jobs together. botcore stores
// only the first outcome of a step, and answers a repeat of it with a success.
//
// With insisting, it is repeated until botcore gives a definite answer or ctx ends: for
// work that must not be done again.
func (h *Held) CommitStep(ctx context.Context, c Commit, insisting bool) error {
	req := &botcorev1.CommitStepRequest{
		Lease: h.lease.proto(), TurnId: string(c.Turn), Key: c.Key, Refs: c.Refs, Outbox: outbox(c.Outbox),
	}
	if c.Result.Failed {
		req.Result = &botcorev1.StepResult{Result: &botcorev1.StepResult_Error{
			Error: &botcorev1.StepError{Message: ErrorText(c.Result.Error)},
		}}
	} else {
		req.Result = &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: c.Result.Value}}
	}
	for _, e := range c.Events {
		req.Events = append(req.Events, &botcorev1.NewEvent{Type: e.Type, Id: e.ID, Data: e.Data})
	}
	return persist(ctx, h, insisting, "CommitStep", h.conn.runtime.CommitStep, req)
}

// StreamText stores a piece of a step's text. offset is where the piece starts
// in the step's text, in bytes. insisting is as for CommitStep.
func (h *Held) StreamText(ctx context.Context, turn core.TurnID, key string, offset int64, text string, insisting bool) error {
	return persist(ctx, h, insisting, "StreamText", h.conn.runtime.StreamText, &botcorev1.StreamTextRequest{
		Lease: h.lease.proto(), TurnId: string(turn), StepKey: key, Offset: offset, Text: text,
	})
}

// EarlyText sends a piece of a step's text to live readers without storing it.
// It is tried once.
func (h *Held) EarlyText(ctx context.Context, turn core.TurnID, key string, offset int64, text string) error {
	_, err := once(ctx, h.conn, h.conn.runtime.StreamText, &botcorev1.StreamTextRequest{
		Lease: h.lease.proto(), TurnId: string(turn), StepKey: key, Offset: offset, Text: text, Early: true,
	})
	return err
}

// Status is how a turn ended.
type Status int

// The ways a runner can end a turn.
const (
	TurnDone Status = iota + 1
	TurnFailed
	TurnCancelled
)

func (s Status) proto() botcorev1.TurnStatus {
	switch s {
	case TurnDone:
		return botcorev1.TurnStatus_TURN_STATUS_DONE
	case TurnFailed:
		return botcorev1.TurnStatus_TURN_STATUS_FAILED
	case TurnCancelled:
		return botcorev1.TurnStatus_TURN_STATUS_CANCELLED
	default:
		return botcorev1.TurnStatus_TURN_STATUS_UNSPECIFIED
	}
}

// End is the end of a turn. Result is JSON, or nil if the turn has none.
type End struct {
	Turn   core.TurnID
	Status Status
	Result json.RawMessage
	Error  string
	Outbox []Job
}

// EndTurn ends a turn. It returns the offer of the thread's next turn, under the
// same lease, or nil if there is none. The lease goes on either way.
//
// A finished turn's result exists nowhere else, so the call is repeated until
// botcore gives a definite answer or ctx ends.
func (h *Held) EndTurn(ctx context.Context, e End) (*Offer, error) {
	res, _, err := insist(ctx, h, "EndTurn", h.conn.runtime.EndTurn, &botcorev1.EndTurnRequest{
		Lease: h.lease.proto(), TurnId: string(e.Turn), Status: e.Status.proto(),
		Result: e.Result, Error: ErrorText(e.Error), Outbox: outbox(e.Outbox),
	})
	if err != nil {
		return nil, err
	}
	return fromOffer(res.GetOffer()), nil
}

// NextTurn asks for the next turn of a thread that is held with no turn running.
// It returns nil if there is none. rt is the runtime that would run it. It starts
// nothing, so it can be repeated.
func (h *Held) NextTurn(ctx context.Context, rt RuntimeInfo) (*Offer, error) {
	res, err := repeat(ctx, h.conn, h.limit, h.conn.runtime.NextTurn, &botcorev1.NextTurnRequest{
		Lease: h.lease.proto(), RuntimeVersion: rt.Version, Capabilities: rt.capabilities(),
	})
	if err != nil {
		return nil, err
	}
	return fromOffer(res.GetOffer()), nil
}

// Save is refs to store outside a step.
type Save struct {
	Refs map[string]string
	// Release also gives the thread up.
	Release bool
	// Unstarted, with Release, is a turn that the runner has accepted, or tried
	// to, and never began to run. It goes back to the queue, uncounted.
	Unstarted core.TurnID
	// Stopped, with Release and without Unstarted, is the turn that ran here and was
	// told to stop because the runner stops. That run counts as no attempt then.
	Stopped core.TurnID
}

// SaveRefs stores refs outside a step, and can give the thread up. It is
// repeated then too: if the first call got through, the lease is gone and the
// second is refused with core.ErrLeaseLost, so it can't overwrite the refs of
// the next owner. After a release, that error therefore means that the thread is
// given up, one way or the other.
//
// With Unstarted, it is repeated for as long as ctx lasts: without the call, the
// turn counts as one that has run.
func (h *Held) SaveRefs(ctx context.Context, s Save) error {
	return persist(ctx, h, s.Unstarted != "", "SaveRefs", h.conn.runtime.SaveRefs, &botcorev1.SaveRefsRequest{
		Lease: h.lease.proto(), Refs: s.Refs, Release: s.Release, UnstartedTurnId: string(s.Unstarted), StoppedTurnId: string(s.Stopped),
	})
}

// persist makes a call that stores something, with insist or with repeat.
func persist[Req, Res any](ctx context.Context, h *Held, insisting bool, name string, call unary[Req, Res], req *Req) (err error) {
	if insisting {
		_, _, err = insist(ctx, h, name, call, req)
	} else {
		_, err = repeat(ctx, h.conn, h.limit, call, req)
	}
	return err
}

// ListEvents reads one page of a log, and says where the log ends. The thread is
// the one under the lease, its parent or one of its children: a runner's token
// reads no other.
func (h *Held) ListEvents(ctx context.Context, th core.ThreadID, after int64, limit int) (events []core.Event, lastSeq int64, err error) {
	return h.conn.listEvents(ctx, h.limit, &botcorev1.ListEventsRequest{
		ThreadId: string(th), AfterSeq: after, Limit: clamp(limit), Lease: h.lease.proto(),
	})
}
