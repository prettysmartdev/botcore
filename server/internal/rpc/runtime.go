package rpc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
	"google.golang.org/protobuf/types/known/durationpb"
)

type runtimeServer struct {
	cmds *command.Commands
	ping time.Duration
	// stopping ends the Work streams.
	stopping context.Context
}

func leaseIn(l *botcorev1.Lease) model.Lease {
	return model.Lease{Thread: l.GetThreadId(), Epoch: l.GetEpoch(), Owner: l.GetRunnerId()}
}

func capsIn(c *botcorev1.Capabilities) model.Capabilities {
	return model.Capabilities{Replay: c.GetReplay(), Steer: c.GetSteer(), Park: c.GetPark()}
}

func refsOut(in map[string]model.Ref) map[string]*botcorev1.Ref {
	out := make(map[string]*botcorev1.Ref, len(in))
	for k, r := range in {
		out[k] = &botcorev1.Ref{Value: r.Value, Seq: r.Seq}
	}
	return out
}

func offerOut(o *model.Offer) *botcorev1.TurnOffer {
	if o == nil {
		return nil
	}
	return &botcorev1.TurnOffer{Lease: leaseOut(o.Lease), TurnId: o.Turn, Runtime: o.Runtime, LeaseTtl: durationpb.New(o.TTL)}
}

func leaseOut(l model.Lease) *botcorev1.Lease {
	return &botcorev1.Lease{ThreadId: l.Thread, Epoch: l.Epoch, RunnerId: l.Owner}
}

func assignmentOut(a *model.Assignment) *botcorev1.Assignment {
	if a == nil {
		return nil
	}
	return &botcorev1.Assignment{
		Lease: leaseOut(a.Lease),
		Thread: &botcorev1.ThreadInfo{
			Id: a.Thread.ID, Scope: a.Thread.Scope, Runtime: a.Thread.Runtime, Refs: refsOut(a.Refs),
			LastSeq: a.Thread.LastSeq, ParentId: a.Thread.ParentID, RootId: a.Thread.RootID, Labels: a.Thread.Labels,
		},
		Turn: &botcorev1.TurnInfo{Id: a.Turn.ID, Input: messagesOut(a.Turn.Input), Attempt: int32(a.Attempt), Trace: traceOut(a.Turn.Trace),
			RuntimeId: a.RuntimeID, TenantId: a.TenantID},
		LeaseTtl: durationpb.New(a.TTL),
	}
}

func traceOut(stored string) *botcorev1.TraceContext {
	parent, state := telemetry.Split(stored)
	if parent == "" {
		return nil
	}
	return &botcorev1.TraceContext{Traceparent: parent, Tracestate: state}
}

// conn is a runner's Work stream as the dispatcher sees it. Send only
// queues: one goroutine writes to the stream.
type conn struct {
	out    chan *botcorev1.WorkResponse
	mu     sync.Mutex // so that nothing is queued after close
	closed bool
	// offers are those that were given to the stream and whose leases may still
	// last, oldest first. Nobody knows whether a message that was written has
	// arrived.
	offers []sentOffer
}

type sentOffer struct {
	lease model.Lease
	until time.Time
}

// close makes Send fail from now on, and returns the leases of the offers that
// the runner may not have got.
func (c *conn) close() []model.Lease {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var left []model.Lease
	for _, o := range c.offers {
		if time.Now().Before(o.until) {
			left = append(left, o.lease)
		}
	}
	c.offers = nil
	return left
}

// sent notes an offer.
func (c *conn) sent(o *model.Offer) {
	now := time.Now()
	c.offers = slices.DeleteFunc(c.offers, func(o sentOffer) bool { return !now.Before(o.until) })
	c.offers = append(c.offers, sentOffer{o.Lease, now.Add(o.TTL)})
}

func (c *conn) Send(ctx context.Context, w model.Work) error {
	var msg *botcorev1.WorkResponse
	switch {
	case w.Offer != nil:
		msg = &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Offer{Offer: offerOut(w.Offer)}}
	case w.Cancel != nil:
		msg = &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Cancel{
			Cancel: &botcorev1.CancelNotice{ThreadId: w.Cancel.Thread, TurnId: w.Cancel.Turn}}}
	case w.Wake != nil:
		msg = &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Wake{Wake: &botcorev1.WakeNotice{ThreadId: w.Wake.Thread}}}
	case w.Deleted != nil:
		d := w.Deleted
		msg = &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Deleted{Deleted: &botcorev1.DeletedNotice{
			Id: d.ID, Take: d.Take, ThreadId: d.Thread, Runtime: d.Runtime, Scope: d.Scope, Refs: refsOut(d.Refs)}}}
	default:
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("the runner's stream has ended")
	}
	// Wakes and deletions come again by themselves, so they leave room for
	// what doesn't. A runner that can't be offered a turn loses its stream.
	if again := w.Wake != nil || w.Deleted != nil; again && len(c.out) >= cap(c.out)/2 {
		return errors.New("the runner's stream is busy")
	}
	select {
	case c.out <- msg:
		if w.Offer != nil {
			c.sent(w.Offer)
		}
		return nil
	default:
		return errors.New("the runner's stream is not taking messages")
	}
}

func (s *runtimeServer) Work(ctx context.Context, req *connect.Request[botcorev1.WorkRequest], stream *connect.ServerStream[botcorev1.WorkResponse]) error {
	id := caller(ctx)
	hello := command.RunnerHello{RunnerID: req.Msg.GetRunnerId(), MaxTurns: int(req.Msg.GetMaxTurns()), Runtimes: map[string]model.RuntimeInfo{}}
	for _, rt := range req.Msg.GetRuntimes() {
		hello.Runtimes[rt.GetName()] = model.RuntimeInfo{Version: rt.GetVersion(), Caps: capsIn(rt.GetCapabilities())}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.stopping, cancel)()
	c := &conn{out: make(chan *botcorev1.WorkResponse, 64)}
	defer func() { s.handBack(ctx, id, c.close()) }()
	done := make(chan *command.Error, 1)
	go func() { done <- s.cmds.Work(ctx, id, hello, c) }()

	// The first message tells the runner it is connected.
	if err := stream.Send(&botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Ping{Ping: &botcorev1.Ping{}}}); err != nil {
		cancel()
		<-done
		return err
	}
	t := time.NewTicker(s.ping)
	defer t.Stop()
	for {
		var msg *botcorev1.WorkResponse
		select {
		case cerr := <-done:
			if cerr != nil {
				return toConnect(cerr)
			}
			if s.stopping.Err() != nil {
				return errStopping()
			}
			return ctxErr(ctx)
		case msg = <-c.out:
		case <-t.C:
			msg = &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Ping{Ping: &botcorev1.Ping{}}}
		}
		if err := stream.Send(msg); err != nil {
			cancel()
			<-done
			return err
		}
	}
}

// handBackTime is how long it may take to take back the offers of one stream, and
// stoppingTime how long that may go on after this instance was told to stop. Calls
// have more than that then, so no stop waits for longer because of it.
const (
	handBackTime = 10 * time.Second
	stoppingTime = 2 * time.Second
)

// handBack takes back what a runner was offered on a stream that has ended, so
// that it goes elsewhere at once. Turns that the runner has accepted stay with it.
func (s *runtimeServer) handBack(ctx context.Context, id command.Identity, offered []model.Lease) {
	// The stream's own context has ended.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handBackTime)
	defer cancel()
	defer context.AfterFunc(s.stopping, func() { time.AfterFunc(stoppingTime, cancel) })()
	for _, l := range offered {
		// If this fails, the offer's lease runs out soon.
		_ = s.cmds.WithdrawOffer(ctx, id, l)
	}
}

func (s *runtimeServer) AcceptTurn(ctx context.Context, req *connect.Request[botcorev1.AcceptTurnRequest]) (*connect.Response[botcorev1.AcceptTurnResponse], error) {
	id := caller(ctx)
	rt := model.RuntimeInfo{Version: req.Msg.GetRuntimeVersion(), Caps: capsIn(req.Msg.GetCapabilities())}
	a, next, cerr := s.cmds.AcceptTurn(ctx, id, leaseIn(req.Msg.GetLease()), req.Msg.GetTurnId(), rt)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.AcceptTurnResponse{Assignment: assignmentOut(a), Offer: offerOut(next)}), nil
}

func (s *runtimeServer) BeginStep(ctx context.Context, req *connect.Request[botcorev1.BeginStepRequest]) (*connect.Response[botcorev1.BeginStepResponse], error) {
	id := caller(ctx)
	m := req.Msg
	spec := model.StepSpec{Rerun: m.GetRerun()}
	switch st := m.GetStep().(type) {
	case *botcorev1.BeginStepRequest_Effect:
		switch st.Effect {
		case botcorev1.Effect_EFFECT_PURE:
			spec.Effect = model.EffectPure
		case botcorev1.Effect_EFFECT_IDEMPOTENT:
			spec.Effect = model.EffectIdempotent
		case botcorev1.Effect_EFFECT_ONCE:
			spec.Effect = model.EffectOnce
		}
	case *botcorev1.BeginStepRequest_Ask:
		spec.Ask = &model.Ask{Question: st.Ask.GetQuestion()}
	case *botcorev1.BeginStepRequest_Spawn:
		spec.Spawn = &model.Spawn{Runtime: st.Spawn.GetRuntime(), Bot: st.Spawn.GetBot(),
			Input: messagesIn(st.Spawn.GetInput()), Refs: st.Spawn.GetRefs()}
	case *botcorev1.BeginStepRequest_Join:
		spec.Join = &model.Join{Threads: st.Join.GetThreadIds()}
	case *botcorev1.BeginStepRequest_Steer:
		spec.Steer = &model.Steer{}
	}
	out, cerr := s.cmds.BeginStep(ctx, id, leaseIn(m.GetLease()), m.GetTurnId(), m.GetKey(), spec)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	res := &botcorev1.BeginStepResponse{}
	switch {
	case out.Done != nil:
		r := &botcorev1.StepResult{}
		if out.Done.State == model.StepFailed {
			r.Result = &botcorev1.StepResult_Error{Error: &botcorev1.StepError{Message: out.Done.Error}}
		} else {
			r.Result = &botcorev1.StepResult_Value{Value: out.Done.Value}
		}
		res.Outcome = &botcorev1.BeginStepResponse_Done{Done: r}
	case out.Unknown:
		res.Outcome = &botcorev1.BeginStepResponse_Unknown{Unknown: &botcorev1.StepUnknown{}}
	case out.Parked:
		res.Outcome = &botcorev1.BeginStepResponse_Parked{Parked: &botcorev1.StepParked{}}
	case out.Wait > 0:
		res.Outcome = &botcorev1.BeginStepResponse_Wait{Wait: &botcorev1.StepWait{RetryAfter: durationpb.New(out.Wait)}}
	default:
		res.Outcome = &botcorev1.BeginStepResponse_Run{Run: &botcorev1.StepRun{Attempt: int32(out.Run)}}
	}
	return connect.NewResponse(res), nil
}

func (s *runtimeServer) CommitStep(ctx context.Context, req *connect.Request[botcorev1.CommitStepRequest]) (*connect.Response[botcorev1.CommitStepResponse], error) {
	id := caller(ctx)
	m := req.Msg
	sc := command.StepCommit{Refs: m.GetRefs()}
	switch r := m.GetResult().GetResult().(type) {
	case *botcorev1.StepResult_Error:
		msg := r.Error.GetMessage()
		sc.Failure = &msg
	case *botcorev1.StepResult_Value:
		sc.Value = r.Value
	}
	for _, e := range m.GetEvents() {
		sc.Events = append(sc.Events, model.NewEvent{Type: e.GetType(), ID: e.GetId(), Data: e.GetData()})
	}
	sc.Outbox = jobsIn(m.GetOutbox())
	last, cerr := s.cmds.CommitStep(ctx, id, leaseIn(m.GetLease()), m.GetTurnId(), m.GetKey(), sc)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.CommitStepResponse{LastSeq: last}), nil
}

func jobsIn(in []*botcorev1.OutboxJob) []model.OutboxJob {
	var out []model.OutboxJob
	for _, j := range in {
		out = append(out, model.OutboxJob{Queue: j.GetQueue(), Kind: j.GetKind(), Data: j.GetData()})
	}
	return out
}

func (s *runtimeServer) StreamText(ctx context.Context, req *connect.Request[botcorev1.StreamTextRequest]) (*connect.Response[botcorev1.StreamTextResponse], error) {
	id := caller(ctx)
	m := req.Msg
	last, cerr := s.cmds.StreamText(ctx, id, leaseIn(m.GetLease()), m.GetTurnId(), m.GetStepKey(), m.GetOffset(), m.GetText(), m.GetEarly())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.StreamTextResponse{LastSeq: last}), nil
}

func (s *runtimeServer) EndTurn(ctx context.Context, req *connect.Request[botcorev1.EndTurnRequest]) (*connect.Response[botcorev1.EndTurnResponse], error) {
	id := caller(ctx)
	m := req.Msg
	var status model.TurnStatus
	switch m.GetStatus() {
	case botcorev1.TurnStatus_TURN_STATUS_DONE:
		status = model.TurnDone
	case botcorev1.TurnStatus_TURN_STATUS_FAILED:
		status = model.TurnFailed
	case botcorev1.TurnStatus_TURN_STATUS_CANCELLED:
		status = model.TurnCancelled
	}
	next, cerr := s.cmds.EndTurn(ctx, id, leaseIn(m.GetLease()), m.GetTurnId(),
		command.TurnEnd{Status: status, Result: m.GetResult(), Error: m.GetError(), Outbox: jobsIn(m.GetOutbox())})
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.EndTurnResponse{Offer: offerOut(next)}), nil
}

func (s *runtimeServer) NextTurn(ctx context.Context, req *connect.Request[botcorev1.NextTurnRequest]) (*connect.Response[botcorev1.NextTurnResponse], error) {
	id := caller(ctx)
	rt := model.RuntimeInfo{Version: req.Msg.GetRuntimeVersion(), Caps: capsIn(req.Msg.GetCapabilities())}
	next, cerr := s.cmds.NextTurn(ctx, id, leaseIn(req.Msg.GetLease()), rt)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.NextTurnResponse{Offer: offerOut(next)}), nil
}

func (s *runtimeServer) DeletionDone(ctx context.Context, req *connect.Request[botcorev1.DeletionDoneRequest]) (*connect.Response[botcorev1.DeletionDoneResponse], error) {
	id := caller(ctx)
	if cerr := s.cmds.DeletionDone(ctx, id, req.Msg.GetRunnerId(), req.Msg.GetId(), req.Msg.GetTake()); cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.DeletionDoneResponse{}), nil
}

func (s *runtimeServer) Heartbeat(ctx context.Context, req *connect.Request[botcorev1.HeartbeatRequest]) (*connect.Response[botcorev1.HeartbeatResponse], error) {
	id := caller(ctx)
	leases := make([]model.Lease, 0, len(req.Msg.GetLeases()))
	for _, l := range req.Msg.GetLeases() {
		leases = append(leases, leaseIn(l))
	}
	states, cerr := s.cmds.Heartbeat(ctx, id, req.Msg.GetRunnerId(), leases)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.HeartbeatResponse{}
	for _, st := range states {
		out.Leases = append(out.Leases, &botcorev1.LeaseState{ThreadId: st.Thread, Lost: st.Lost, CancelledTurnId: st.CancelledTurn,
			Waiting: st.Waiting, RunningTurnId: st.RunningTurn, NotRenewed: st.NotRenewed})
	}
	return connect.NewResponse(out), nil
}

func (s *runtimeServer) SaveRefs(ctx context.Context, req *connect.Request[botcorev1.SaveRefsRequest]) (*connect.Response[botcorev1.SaveRefsResponse], error) {
	id := caller(ctx)
	var last int64
	var cerr *command.Error
	stopped := req.Msg.GetStoppedTurnId()
	switch {
	case stopped == "":
		last, cerr = s.cmds.SaveRefs(ctx, id, leaseIn(req.Msg.GetLease()), req.Msg.GetRefs(), req.Msg.GetRelease(), req.Msg.GetUnstartedTurnId())
	case !req.Msg.GetRelease() || req.Msg.GetUnstartedTurnId() != "":
		cerr = &command.Error{Code: command.CodeInvalid, Message: "a stopped turn can only be handed back with release, and without an unstarted one"}
	default:
		last, cerr = s.cmds.GiveUp(ctx, id, leaseIn(req.Msg.GetLease()), req.Msg.GetRefs(), stopped)
	}
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.SaveRefsResponse{LastSeq: last}), nil
}
