package wiretest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Backend is what a stand-in does behind the protocol for runners, in plain
// types. An error it returns reaches the SDK as botcore would send it.
type Backend interface {
	// Work serves one runner's stream until it returns.
	Work(ctx context.Context, h wire.Hello, send func(Notice) error) error
	AcceptTurn(l wire.Lease, turn core.TurnID, rt wire.RuntimeInfo) (*wire.Assignment, *wire.Offer, error)
	BeginStep(l wire.Lease, b wire.Begin) (wire.Outcome, error)
	CommitStep(l wire.Lease, c wire.Commit) error
	StreamText(l wire.Lease, turn core.TurnID, t Text) error
	EndTurn(l wire.Lease, e wire.End) (*wire.Offer, error)
	NextTurn(l wire.Lease, rt wire.RuntimeInfo) (*wire.Offer, error)
	SaveRefs(l wire.Lease, s wire.Save) error
	Heartbeat(leases []wire.Lease) ([]wire.LeaseState, error)
	DeletionDone(runner string, id int64, take string) error
	// ListEvents is the one client call that a runner makes, for its history.
	// The lease is zero if the call has none, as that of an app.
	ListEvents(l wire.Lease, th core.ThreadID, after int64, limit int) (events []core.Event, last int64, err error)
}

// Notice is something to send on a work stream. The first field that is set
// counts. With none, it is a ping.
type Notice struct {
	Offer   *wire.Offer
	Cancel  *Cancel
	Wake    core.ThreadID
	Deleted *wire.Deletion
}

// Cancel names a running turn that was cancelled.
type Cancel struct {
	Thread core.ThreadID
	Turn   core.TurnID
}

// Text is a piece of a step's text.
type Text struct {
	Key    string
	Offset int64
	Text   string
	// Early says that the piece is only for live readers.
	Early bool
}

// Serve serves a Backend until the test ends, and returns its URL.
func Serve(t testing.TB, b Backend) string {
	mux := http.NewServeMux()
	mux.Handle(botcorev1connect.NewRuntimeServiceHandler(runtimeService{b: b}))
	mux.Handle(botcorev1connect.NewClientServiceHandler(historyService{b: b}))
	return serve(t, mux)
}

func serve(t testing.TB, h http.Handler) string {
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv.URL
}

// answer builds a handler's return values.
func answer[T any](res *T, err error) (*connect.Response[T], error) {
	if err != nil {
		return nil, toError(err)
	}
	return connect.NewResponse(res), nil
}

func toError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrUnreachable) {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	var e *core.Error
	if !errors.As(err, &e) {
		return connect.NewError(connect.CodeUnknown, err)
	}
	code := botcorev1.ErrorCode(99) // from the future
	for c, known := range map[botcorev1.ErrorCode]core.Code{
		botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST:          core.CodeLeaseLost,
		botcorev1.ErrorCode_ERROR_CODE_PARKED:              core.CodeParked,
		botcorev1.ErrorCode_ERROR_CODE_BUSY:                core.CodeBusy,
		botcorev1.ErrorCode_ERROR_CODE_DENIED:              core.CodeDenied,
		botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND:           core.CodeNotFound,
		botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION: core.CodeUnsupportedVersion,
		botcorev1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN:     core.CodeOutcomeUnknown,
		botcorev1.ErrorCode_ERROR_CODE_INVALID:             core.CodeInvalid,
		botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED:      core.CodeLimitExceeded,
		botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN:        core.CodeHasChildren,
		botcorev1.ErrorCode_ERROR_CODE_INTERNAL:            core.CodeInternal,
		botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE:         core.CodeUnavailable,
	} {
		if known == e.Code {
			code = c
		}
	}
	// Unavailable on purpose: the detail has to win over the Connect code.
	ce := connect.NewError(connect.CodeUnavailable, errors.New(e.Message))
	d, derr := connect.NewErrorDetail(&botcorev1.ErrorDetail{Code: code, Message: e.Message, Fix: e.Fix})
	if derr != nil {
		return derr
	}
	ce.AddDetail(d)
	return ce
}

type runtimeService struct {
	botcorev1connect.UnimplementedRuntimeServiceHandler
	b Backend
}

func fromLease(l *botcorev1.Lease) wire.Lease {
	return wire.Lease{Thread: core.ThreadID(l.GetThreadId()), Epoch: l.GetEpoch(), RunnerID: l.GetRunnerId()}
}

func fromRuntime(name, version string, c *botcorev1.Capabilities) wire.RuntimeInfo {
	return wire.RuntimeInfo{Name: name, Version: version, Replay: c.GetReplay(), Steer: c.GetSteer(), Park: c.GetPark()}
}

func (s runtimeService) Work(ctx context.Context, req *connect.Request[botcorev1.WorkRequest], stream *connect.ServerStream[botcorev1.WorkResponse]) error {
	h := wire.Hello{RunnerID: req.Msg.GetRunnerId(), MaxTurns: int(req.Msg.GetMaxTurns())}
	for _, r := range req.Msg.GetRuntimes() {
		h.Runtimes = append(h.Runtimes, fromRuntime(r.GetName(), r.GetVersion(), r.GetCapabilities()))
	}
	return toError(s.b.Work(ctx, h, func(n Notice) error { return stream.Send(toNotice(n)) }))
}

func toNotice(n Notice) *botcorev1.WorkResponse {
	switch {
	case n.Offer != nil:
		return &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Offer{Offer: toOffer(n.Offer)}}
	case n.Cancel != nil:
		return &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Cancel{
			Cancel: &botcorev1.CancelNotice{ThreadId: string(n.Cancel.Thread), TurnId: string(n.Cancel.Turn)},
		}}
	case n.Wake != "":
		return &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Wake{Wake: &botcorev1.WakeNotice{ThreadId: string(n.Wake)}}}
	case n.Deleted != nil:
		return &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Deleted{Deleted: &botcorev1.DeletedNotice{
			Id: n.Deleted.ID, Take: n.Deleted.Take, ThreadId: string(n.Deleted.Thread), Runtime: n.Deleted.Runtime,
			Scope: n.Deleted.Scope, Refs: toRefs(n.Deleted.Refs),
		}}}
	default:
		return &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Ping{Ping: &botcorev1.Ping{}}}
	}
}

func (s runtimeService) AcceptTurn(_ context.Context, req *connect.Request[botcorev1.AcceptTurnRequest]) (*connect.Response[botcorev1.AcceptTurnResponse], error) {
	rt := fromRuntime("", req.Msg.GetRuntimeVersion(), req.Msg.GetCapabilities())
	a, next, err := s.b.AcceptTurn(fromLease(req.Msg.GetLease()), core.TurnID(req.Msg.GetTurnId()), rt)
	return answer(&botcorev1.AcceptTurnResponse{Assignment: toAssignment(a), Offer: toOffer(next)}, err)
}

func (s runtimeService) BeginStep(_ context.Context, req *connect.Request[botcorev1.BeginStepRequest]) (*connect.Response[botcorev1.BeginStepResponse], error) {
	m := req.Msg
	b := wire.Begin{
		Turn: core.TurnID(m.GetTurnId()), Key: m.GetKey(), Effect: wire.Effect(m.GetEffect()),
		Ask: m.GetAsk().GetQuestion(), Steer: m.GetSteer() != nil, Rerun: m.GetRerun(),
	}
	if sp := m.GetSpawn(); sp != nil {
		b.Spawn = &wire.Spawn{Runtime: sp.GetRuntime(), Bot: sp.GetBot(), Input: fromMessages(sp.GetInput()), Refs: sp.GetRefs()}
	}
	for _, id := range m.GetJoin().GetThreadIds() {
		b.Join = append(b.Join, core.ThreadID(id))
	}
	o, err := s.b.BeginStep(fromLease(m.GetLease()), b)
	return answer(toOutcome(o), err)
}

func toOutcome(o wire.Outcome) *botcorev1.BeginStepResponse {
	res := &botcorev1.BeginStepResponse{}
	switch o.Decision {
	case wire.Run:
		res.Outcome = &botcorev1.BeginStepResponse_Run{Run: &botcorev1.StepRun{Attempt: int32(o.Attempt)}}
	case wire.Done:
		r := &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: o.Result.Value}}
		if o.Result.Failed {
			r.Result = &botcorev1.StepResult_Error{Error: &botcorev1.StepError{Message: o.Result.Error}}
		}
		res.Outcome = &botcorev1.BeginStepResponse_Done{Done: r}
	case wire.Unknown:
		res.Outcome = &botcorev1.BeginStepResponse_Unknown{Unknown: &botcorev1.StepUnknown{}}
	case wire.Parked:
		res.Outcome = &botcorev1.BeginStepResponse_Parked{Parked: &botcorev1.StepParked{}}
	case wire.Wait:
		res.Outcome = &botcorev1.BeginStepResponse_Wait{Wait: &botcorev1.StepWait{RetryAfter: durationpb.New(o.RetryAfter)}}
	}
	return res
}

func jobs(in []*botcorev1.OutboxJob) []wire.Job {
	var out []wire.Job
	for _, j := range in {
		out = append(out, wire.Job{Queue: j.GetQueue(), Kind: j.GetKind(), Data: j.GetData()})
	}
	return out
}

func (s runtimeService) CommitStep(_ context.Context, req *connect.Request[botcorev1.CommitStepRequest]) (*connect.Response[botcorev1.CommitStepResponse], error) {
	m := req.Msg
	c := wire.Commit{Turn: core.TurnID(m.GetTurnId()), Key: m.GetKey(), Refs: m.GetRefs(), Outbox: jobs(m.GetOutbox())}
	if e, ok := m.GetResult().GetResult().(*botcorev1.StepResult_Error); ok {
		c.Result = wire.Result{Failed: true, Error: e.Error.GetMessage()}
	} else {
		c.Result = wire.Result{Value: m.GetResult().GetValue()}
	}
	for _, e := range m.GetEvents() {
		c.Events = append(c.Events, wire.NewEvent{Type: e.GetType(), ID: e.GetId(), Data: e.GetData()})
	}
	return answer(&botcorev1.CommitStepResponse{}, s.b.CommitStep(fromLease(m.GetLease()), c))
}

func (s runtimeService) StreamText(_ context.Context, req *connect.Request[botcorev1.StreamTextRequest]) (*connect.Response[botcorev1.StreamTextResponse], error) {
	m := req.Msg
	t := Text{Key: m.GetStepKey(), Offset: m.GetOffset(), Text: m.GetText(), Early: m.GetEarly()}
	return answer(&botcorev1.StreamTextResponse{}, s.b.StreamText(fromLease(m.GetLease()), core.TurnID(m.GetTurnId()), t))
}

func (s runtimeService) EndTurn(_ context.Context, req *connect.Request[botcorev1.EndTurnRequest]) (*connect.Response[botcorev1.EndTurnResponse], error) {
	m := req.Msg
	e := wire.End{Turn: core.TurnID(m.GetTurnId()), Result: m.GetResult(), Error: m.GetError(), Outbox: jobs(m.GetOutbox())}
	switch m.GetStatus() {
	case botcorev1.TurnStatus_TURN_STATUS_DONE:
		e.Status = wire.TurnDone
	case botcorev1.TurnStatus_TURN_STATUS_FAILED:
		e.Status = wire.TurnFailed
	case botcorev1.TurnStatus_TURN_STATUS_CANCELLED:
		e.Status = wire.TurnCancelled
	}
	next, err := s.b.EndTurn(fromLease(m.GetLease()), e)
	return answer(&botcorev1.EndTurnResponse{Offer: toOffer(next)}, err)
}

func (s runtimeService) NextTurn(_ context.Context, req *connect.Request[botcorev1.NextTurnRequest]) (*connect.Response[botcorev1.NextTurnResponse], error) {
	next, err := s.b.NextTurn(fromLease(req.Msg.GetLease()), fromRuntime("", req.Msg.GetRuntimeVersion(), req.Msg.GetCapabilities()))
	return answer(&botcorev1.NextTurnResponse{Offer: toOffer(next)}, err)
}

func (s runtimeService) SaveRefs(_ context.Context, req *connect.Request[botcorev1.SaveRefsRequest]) (*connect.Response[botcorev1.SaveRefsResponse], error) {
	save := wire.Save{Refs: req.Msg.GetRefs(), Release: req.Msg.GetRelease(), Unstarted: core.TurnID(req.Msg.GetUnstartedTurnId()),
		Stopped: core.TurnID(req.Msg.GetStoppedTurnId())}
	return answer(&botcorev1.SaveRefsResponse{}, s.b.SaveRefs(fromLease(req.Msg.GetLease()), save))
}

func (s runtimeService) Heartbeat(_ context.Context, req *connect.Request[botcorev1.HeartbeatRequest]) (*connect.Response[botcorev1.HeartbeatResponse], error) {
	var leases []wire.Lease
	for _, l := range req.Msg.GetLeases() {
		leases = append(leases, fromLease(l))
	}
	states, err := s.b.Heartbeat(leases)
	res := &botcorev1.HeartbeatResponse{}
	for _, st := range states {
		res.Leases = append(res.Leases, &botcorev1.LeaseState{
			ThreadId: string(st.Thread), Lost: st.Lost, CancelledTurnId: string(st.Cancelled), Waiting: st.Waiting,
			NotRenewed: st.NotRenewed,
		})
	}
	return answer(res, err)
}

func (s runtimeService) DeletionDone(_ context.Context, req *connect.Request[botcorev1.DeletionDoneRequest]) (*connect.Response[botcorev1.DeletionDoneResponse], error) {
	return answer(&botcorev1.DeletionDoneResponse{}, s.b.DeletionDone(req.Msg.GetRunnerId(), req.Msg.GetId(), req.Msg.GetTake()))
}

// historyService answers the one client call that runners make.
type historyService struct {
	botcorev1connect.UnimplementedClientServiceHandler
	b Backend
}

func (s historyService) ListEvents(_ context.Context, req *connect.Request[botcorev1.ListEventsRequest]) (*connect.Response[botcorev1.ListEventsResponse], error) {
	events, last, err := s.b.ListEvents(fromLease(req.Msg.GetLease()), core.ThreadID(req.Msg.GetThreadId()), req.Msg.GetAfterSeq(), int(req.Msg.GetLimit()))
	res := &botcorev1.ListEventsResponse{LastSeq: last}
	for _, e := range events {
		res.Events = append(res.Events, &botcorev1.Event{
			ThreadId: string(e.Thread), Seq: e.Seq, TurnId: string(e.Turn), StepKey: e.StepKey,
			Type: e.Type, Id: e.ID, Data: e.Data, Time: timestamppb.New(e.Time),
		})
	}
	return answer(res, err)
}

func toRefs(in map[string]wire.Ref) map[string]*botcorev1.Ref {
	refs := make(map[string]*botcorev1.Ref, len(in))
	for k, r := range in {
		refs[k] = &botcorev1.Ref{Value: r.Value, Seq: r.Seq}
	}
	return refs
}

func toLease(l wire.Lease) *botcorev1.Lease {
	return &botcorev1.Lease{ThreadId: string(l.Thread), Epoch: l.Epoch, RunnerId: l.RunnerID}
}

func toOffer(o *wire.Offer) *botcorev1.TurnOffer {
	if o == nil {
		return nil
	}
	return &botcorev1.TurnOffer{Lease: toLease(o.Lease), TurnId: string(o.Turn), Runtime: o.Runtime, LeaseTtl: durationpb.New(o.TTL)}
}

func toAssignment(a *wire.Assignment) *botcorev1.Assignment {
	if a == nil {
		return nil
	}
	input := make([]*botcorev1.Message, 0, len(a.Turn.Input))
	for _, m := range a.Turn.Input {
		input = append(input, &botcorev1.Message{Role: m.Role, Text: m.Text})
	}
	return &botcorev1.Assignment{
		Lease: toLease(a.Lease),
		Thread: &botcorev1.ThreadInfo{
			Id: string(a.Thread.ID), Scope: a.Thread.Scope, Runtime: a.Thread.Runtime, Refs: toRefs(a.Thread.Refs), LastSeq: a.Thread.LastSeq,
		},
		Turn: &botcorev1.TurnInfo{Id: string(a.Turn.ID), Input: input, Attempt: int32(a.Turn.Attempt), Trace: toTrace(a.Turn.Trace),
			RuntimeId: a.Turn.RuntimeID, TenantId: a.Turn.TenantID},
		LeaseTtl: durationpb.New(a.TTL),
	}
}

func toTrace(t wire.TraceContext) *botcorev1.TraceContext {
	if t == (wire.TraceContext{}) {
		return nil
	}
	return &botcorev1.TraceContext{Traceparent: t.Parent, Tracestate: t.State}
}

func fromMessages(in []*botcorev1.Message) []core.Message {
	var out []core.Message
	for _, m := range in {
		out = append(out, core.Message{Role: m.GetRole(), Text: m.GetText()})
	}
	return out
}
