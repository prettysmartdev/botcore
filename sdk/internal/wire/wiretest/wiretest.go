// Package wiretest is a scripted stand-in for botcore, for the SDK's own tests.
// It speaks the real protocol, and is scripted in the wire package's plain
// types so that the tests above it need no generated code.
package wiretest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// ErrUnreachable, returned by a hook or given to FailNext, looks like a
// transport error to the SDK.
var ErrUnreachable = errors.New("unreachable")

// ErrPlain looks like an error that carries no botcore detail.
var ErrPlain = errors.New("something odd")

// Hooks replace the default behaviour, one call each. A nil hook leaves it.
type Hooks struct {
	// Begin: by default a step runs, and once committed returns what was
	// stored.
	Begin func(wire.Begin) (wire.Outcome, error)
	// Commit: by default a step is stored.
	Commit func(wire.Commit) error
	// End: by default there is no next turn.
	End func(wire.End) (*wire.Assignment, error)
	// Heartbeat: by default every lease is renewed.
	Heartbeat func([]wire.Lease) ([]wire.LeaseState, error)
}

// Text is a recorded StreamText.
type Text struct {
	Key    string
	Offset int64
	Text   string
}

// Submit is a recorded Submit.
type Submit struct {
	Thread core.ThreadID
	Input  []core.Message
	Key    string
}

// Server is the stand-in. The recorded calls are read through its methods.
type Server struct {
	URL   string
	hooks Hooks
	work  chan *botcorev1.WorkResponse
	drop  chan struct{}

	mu      sync.Mutex
	stored  map[string]wire.Result
	fail    map[string][]error
	calls   map[string]int
	headers []http.Header
	hellos  []wire.Hello
	leases  []wire.Lease
	begins  []wire.Begin
	commits []wire.Commit
	ends    []wire.End
	texts   []Text
	threads []wire.NewThread
	submits []Submit
	targets []string
	events  []core.Event
}

// New starts a Server that stops with the test.
func New(t testing.TB, hooks Hooks) *Server {
	s := &Server{
		hooks:  hooks,
		work:   make(chan *botcorev1.WorkResponse, 16),
		drop:   make(chan struct{}),
		stored: make(map[string]wire.Result),
		fail:   make(map[string][]error),
		calls:  make(map[string]int),
	}
	mux := http.NewServeMux()
	mux.Handle(botcorev1connect.NewRuntimeServiceHandler(runtimeService{Server: s}))
	mux.Handle(botcorev1connect.NewClientServiceHandler(clientService{Server: s}))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.headers = append(s.headers, r.Header.Clone())
		s.mu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	s.URL = srv.URL
	return s
}

// FailNext makes the next calls of a method, such as "Submit", fail with errs.
func (s *Server) FailNext(method string, errs ...error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[method] = append(s.fail[method], errs...)
}

// SetEvents sets the log that ListEvents reads.
func (s *Server) SetEvents(events []core.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = events
}

// Assign sends an assignment on the work stream.
func (s *Server) Assign(a wire.Assignment) {
	s.work <- &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Assignment{Assignment: toAssignment(&a)}}
}

// Cancel sends a cancel notice on the work stream.
func (s *Server) Cancel(th core.ThreadID, turn core.TurnID) {
	s.work <- &botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Cancel{
		Cancel: &botcorev1.CancelNotice{ThreadId: string(th), TurnId: string(turn)},
	}}
}

// DropStream ends the work stream that is open now.
func (s *Server) DropStream() { s.drop <- struct{}{} }

// Calls returns how often a method was called, failed calls included.
func (s *Server) Calls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

func recorded[T any](s *Server, list *[]T) []T {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(*list)
}

// These return what was recorded so far, in order.

func (s *Server) Headers() []http.Header    { return recorded(s, &s.headers) }
func (s *Server) Hellos() []wire.Hello      { return recorded(s, &s.hellos) }
func (s *Server) Leases() []wire.Lease      { return recorded(s, &s.leases) }
func (s *Server) Begins() []wire.Begin      { return recorded(s, &s.begins) }
func (s *Server) Commits() []wire.Commit    { return recorded(s, &s.commits) }
func (s *Server) Ends() []wire.End          { return recorded(s, &s.ends) }
func (s *Server) Texts() []Text             { return recorded(s, &s.texts) }
func (s *Server) Threads() []wire.NewThread { return recorded(s, &s.threads) }
func (s *Server) Submits() []Submit         { return recorded(s, &s.submits) }

// Targets lists the cancels and deletes, such as "cancel tree x".
func (s *Server) Targets() []string { return recorded(s, &s.targets) }

// enter counts a call and returns the failure scripted for it, if any.
func (s *Server) enter(method string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[method]++
	if q := s.fail[method]; len(q) > 0 {
		s.fail[method] = q[1:]
		return toError(q[0])
	}
	return nil
}

func (s *Server) record(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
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
	*Server
}

func (s runtimeService) lease(l *botcorev1.Lease) wire.Lease {
	return wire.Lease{Thread: core.ThreadID(l.GetThreadId()), Epoch: l.GetEpoch(), RunnerID: l.GetRunnerId()}
}

func (s runtimeService) Work(ctx context.Context, req *connect.Request[botcorev1.WorkRequest], stream *connect.ServerStream[botcorev1.WorkResponse]) error {
	if err := s.enter("Work"); err != nil {
		return err
	}
	h := wire.Hello{RunnerID: req.Msg.GetRunnerId(), MaxTurns: int(req.Msg.GetMaxTurns())}
	for _, r := range req.Msg.GetRuntimes() {
		c := r.GetCapabilities()
		h.Runtimes = append(h.Runtimes, wire.RuntimeInfo{
			Name: r.GetName(), Version: r.GetVersion(), Replay: c.GetReplay(), Steer: c.GetSteer(), Park: c.GetPark(),
		})
	}
	s.record(func() { s.hellos = append(s.hellos, h) })
	if err := stream.Send(&botcorev1.WorkResponse{Message: &botcorev1.WorkResponse_Ping{Ping: &botcorev1.Ping{}}}); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.drop:
			return nil
		case m := <-s.work:
			if err := stream.Send(m); err != nil {
				return err
			}
		}
	}
}

func (s runtimeService) BeginStep(_ context.Context, req *connect.Request[botcorev1.BeginStepRequest]) (*connect.Response[botcorev1.BeginStepResponse], error) {
	if err := s.enter("BeginStep"); err != nil {
		return nil, err
	}
	m := req.Msg
	b := wire.Begin{Turn: core.TurnID(m.GetTurnId()), Key: m.GetKey(), Effect: wire.Effect(m.GetEffect()), Ask: m.GetAsk().GetQuestion()}
	if sp := m.GetSpawn(); sp != nil {
		b.Spawn = &wire.Spawn{Runtime: sp.GetRuntime(), Input: fromMessages(sp.GetInput()), Refs: sp.GetRefs()}
	}
	for _, id := range m.GetJoin().GetThreadIds() {
		b.Join = append(b.Join, core.ThreadID(id))
	}
	s.record(func() {
		s.begins = append(s.begins, b)
		s.leases = append(s.leases, s.lease(m.GetLease()))
	})
	var o wire.Outcome
	if s.hooks.Begin != nil {
		var err error
		if o, err = s.hooks.Begin(b); err != nil {
			return nil, toError(err)
		}
	} else {
		s.record(func() {
			o = wire.Outcome{Decision: wire.Run, Attempt: 1}
			if r, ok := s.stored[m.GetTurnId()+"/"+m.GetKey()]; ok {
				o = wire.Outcome{Decision: wire.Done, Result: r}
			}
		})
	}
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
	return connect.NewResponse(res), nil
}

func (s runtimeService) CommitStep(_ context.Context, req *connect.Request[botcorev1.CommitStepRequest]) (*connect.Response[botcorev1.CommitStepResponse], error) {
	if err := s.enter("CommitStep"); err != nil {
		return nil, err
	}
	m := req.Msg
	c := wire.Commit{Turn: core.TurnID(m.GetTurnId()), Key: m.GetKey(), Refs: m.GetRefs()}
	if e, ok := m.GetResult().GetResult().(*botcorev1.StepResult_Error); ok {
		c.Result = wire.Result{Failed: true, Error: e.Error.GetMessage()}
	} else {
		c.Result = wire.Result{Value: m.GetResult().GetValue()}
	}
	for _, e := range m.GetEvents() {
		c.Events = append(c.Events, wire.NewEvent{Type: e.GetType(), ID: e.GetId(), Data: e.GetData()})
	}
	if s.hooks.Commit != nil {
		if err := s.hooks.Commit(c); err != nil {
			return nil, toError(err)
		}
	}
	s.record(func() {
		s.commits = append(s.commits, c)
		s.stored[m.GetTurnId()+"/"+m.GetKey()] = c.Result
	})
	return connect.NewResponse(&botcorev1.CommitStepResponse{}), nil
}

func (s runtimeService) StreamText(_ context.Context, req *connect.Request[botcorev1.StreamTextRequest]) (*connect.Response[botcorev1.StreamTextResponse], error) {
	if err := s.enter("StreamText"); err != nil {
		return nil, err
	}
	s.record(func() {
		s.texts = append(s.texts, Text{Key: req.Msg.GetStepKey(), Offset: req.Msg.GetOffset(), Text: req.Msg.GetText()})
	})
	return connect.NewResponse(&botcorev1.StreamTextResponse{}), nil
}

func (s runtimeService) EndTurn(_ context.Context, req *connect.Request[botcorev1.EndTurnRequest]) (*connect.Response[botcorev1.EndTurnResponse], error) {
	if err := s.enter("EndTurn"); err != nil {
		return nil, err
	}
	m := req.Msg
	e := wire.End{Turn: core.TurnID(m.GetTurnId()), Result: m.GetResult(), Error: m.GetError()}
	switch m.GetStatus() {
	case botcorev1.TurnStatus_TURN_STATUS_DONE:
		e.Status = wire.TurnDone
	case botcorev1.TurnStatus_TURN_STATUS_FAILED:
		e.Status = wire.TurnFailed
	case botcorev1.TurnStatus_TURN_STATUS_CANCELLED:
		e.Status = wire.TurnCancelled
	}
	s.record(func() { s.ends = append(s.ends, e) })
	var next *wire.Assignment
	if s.hooks.End != nil {
		var err error
		if next, err = s.hooks.End(e); err != nil {
			return nil, toError(err)
		}
	}
	return connect.NewResponse(&botcorev1.EndTurnResponse{Next: toAssignment(next)}), nil
}

func (s runtimeService) Heartbeat(_ context.Context, req *connect.Request[botcorev1.HeartbeatRequest]) (*connect.Response[botcorev1.HeartbeatResponse], error) {
	if err := s.enter("Heartbeat"); err != nil {
		return nil, err
	}
	var leases []wire.Lease
	for _, l := range req.Msg.GetLeases() {
		leases = append(leases, s.lease(l))
	}
	var states []wire.LeaseState
	if s.hooks.Heartbeat != nil {
		var err error
		if states, err = s.hooks.Heartbeat(leases); err != nil {
			return nil, toError(err)
		}
	} else {
		for _, l := range leases {
			states = append(states, wire.LeaseState{Thread: l.Thread})
		}
	}
	res := &botcorev1.HeartbeatResponse{}
	for _, st := range states {
		res.Leases = append(res.Leases, &botcorev1.LeaseState{
			ThreadId: string(st.Thread), Lost: st.Lost, CancelledTurnId: string(st.Cancelled),
		})
	}
	return connect.NewResponse(res), nil
}

func (s runtimeService) SaveRefs(context.Context, *connect.Request[botcorev1.SaveRefsRequest]) (*connect.Response[botcorev1.SaveRefsResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("the SDK doesn't use this yet"))
}

type clientService struct {
	botcorev1connect.UnimplementedClientServiceHandler
	*Server
}

func (s clientService) CreateThread(_ context.Context, req *connect.Request[botcorev1.CreateThreadRequest]) (*connect.Response[botcorev1.CreateThreadResponse], error) {
	if err := s.enter("CreateThread"); err != nil {
		return nil, err
	}
	var id string
	s.record(func() {
		s.threads = append(s.threads, wire.NewThread{
			Scope: req.Msg.GetScope(), Labels: req.Msg.GetLabels(), Runtime: req.Msg.GetRuntime(), Bot: req.Msg.GetBot(),
		})
		id = "thread-" + strconv.Itoa(len(s.threads))
	})
	return connect.NewResponse(&botcorev1.CreateThreadResponse{ThreadId: id}), nil
}

func (s clientService) Submit(_ context.Context, req *connect.Request[botcorev1.SubmitRequest]) (*connect.Response[botcorev1.SubmitResponse], error) {
	if err := s.enter("Submit"); err != nil {
		return nil, err
	}
	res := &botcorev1.SubmitResponse{}
	s.record(func() {
		for i, old := range s.submits {
			if old.Key != "" && old.Key == req.Msg.GetKey() {
				res.TurnId = "turn-" + strconv.Itoa(i+1)
				return
			}
		}
		s.submits = append(s.submits, Submit{
			Thread: core.ThreadID(req.Msg.GetThreadId()), Input: fromMessages(req.Msg.GetInput()), Key: req.Msg.GetKey(),
		})
		res.TurnId, res.Created = "turn-"+strconv.Itoa(len(s.submits)), true
	})
	return connect.NewResponse(res), nil
}

func (s clientService) Answer(_ context.Context, req *connect.Request[botcorev1.AnswerRequest]) (*connect.Response[botcorev1.AnswerResponse], error) {
	if err := s.enter("Answer"); err != nil {
		return nil, err
	}
	res := &botcorev1.AnswerResponse{}
	s.record(func() {
		k := req.Msg.GetThreadId() + "/" + req.Msg.GetTurnId() + "/" + req.Msg.GetKey()
		if _, answered := s.stored[k]; !answered {
			s.stored[k] = wire.Result{Value: req.Msg.GetAnswer()}
			s.targets = append(s.targets, "answer "+k+" "+string(req.Msg.GetAnswer()))
			res.Accepted = true
		}
	})
	return connect.NewResponse(res), nil
}

func (s clientService) Cancel(_ context.Context, req *connect.Request[botcorev1.CancelRequest]) (*connect.Response[botcorev1.CancelResponse], error) {
	if err := s.enter("Cancel"); err != nil {
		return nil, err
	}
	var target string
	switch t := req.Msg.GetTarget().(type) {
	case *botcorev1.CancelRequest_TurnId:
		target = "turn " + t.TurnId
	case *botcorev1.CancelRequest_ThreadId:
		target = "thread " + t.ThreadId
	case *botcorev1.CancelRequest_TreeId:
		target = "tree " + t.TreeId
	}
	s.record(func() { s.targets = append(s.targets, "cancel "+target) })
	return connect.NewResponse(&botcorev1.CancelResponse{}), nil
}

func (s clientService) Delete(_ context.Context, req *connect.Request[botcorev1.DeleteRequest]) (*connect.Response[botcorev1.DeleteResponse], error) {
	if err := s.enter("Delete"); err != nil {
		return nil, err
	}
	what := "delete thread "
	if req.Msg.GetTree() {
		what = "delete tree "
	}
	s.record(func() { s.targets = append(s.targets, what+req.Msg.GetThreadId()) })
	return connect.NewResponse(&botcorev1.DeleteResponse{}), nil
}

// ListEvents gives two events at a time unless asked for fewer.
func (s clientService) ListEvents(_ context.Context, req *connect.Request[botcorev1.ListEventsRequest]) (*connect.Response[botcorev1.ListEventsResponse], error) {
	if err := s.enter("ListEvents"); err != nil {
		return nil, err
	}
	limit := 2
	if l := int(req.Msg.GetLimit()); l == 1 {
		limit = l
	}
	res := &botcorev1.ListEventsResponse{}
	s.record(func() {
		for _, e := range s.events {
			res.LastSeq = e.Seq
			if e.Seq > req.Msg.GetAfterSeq() && len(res.Events) < limit {
				res.Events = append(res.Events, &botcorev1.Event{
					ThreadId: string(e.Thread), Seq: e.Seq, TurnId: string(e.Turn), StepKey: e.StepKey,
					Type: e.Type, Id: e.ID, Data: e.Data, Time: timestamppb.New(e.Time),
				})
			}
		}
	})
	return connect.NewResponse(res), nil
}

func toAssignment(a *wire.Assignment) *botcorev1.Assignment {
	if a == nil {
		return nil
	}
	refs := make(map[string]*botcorev1.Ref)
	for k, r := range a.Thread.Refs {
		refs[k] = &botcorev1.Ref{Value: r.Value, Seq: r.Seq}
	}
	input := make([]*botcorev1.Message, 0, len(a.Turn.Input))
	for _, m := range a.Turn.Input {
		input = append(input, &botcorev1.Message{Role: m.Role, Text: m.Text})
	}
	return &botcorev1.Assignment{
		Lease: &botcorev1.Lease{ThreadId: string(a.Lease.Thread), Epoch: a.Lease.Epoch, RunnerId: a.Lease.RunnerID},
		Thread: &botcorev1.ThreadInfo{
			Id: string(a.Thread.ID), Scope: a.Thread.Scope, Runtime: a.Thread.Runtime, Refs: refs, LastSeq: a.Thread.LastSeq,
		},
		Turn:     &botcorev1.TurnInfo{Id: string(a.Turn.ID), Input: input},
		LeaseTtl: durationpb.New(a.TTL),
	}
}

func fromMessages(in []*botcorev1.Message) []core.Message {
	var out []core.Message
	for _, m := range in {
		out = append(out, core.Message{Role: m.GetRole(), Text: m.GetText()})
	}
	return out
}

// Wait fails the test if ok doesn't become true soon.
func Wait(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
